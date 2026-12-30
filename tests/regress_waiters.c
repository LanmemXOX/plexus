/*
 * 文件：regress_waiters.c
 * 创建日期：2026-12-22
 * 功能：等待位图回归（断连清位、混合存活/死亡、连接 ID 复用不漏唤醒、残留归零）。
 * 说明：发布者连接始终存活，用来证明残留不会因为存活连接而被掩盖。
 * 用法：regress_waiters <topic> <subscribers>
 * 退出码：0 通过，1 失败，2 用法错误。
 * 历史:
 *   2026-12-22 新增等待位图回归测试。
 *   2026-12-28 按新版 doc/coding-standards.md 统一结构体标签、静态全局 s_ 前缀、声明位置与注释。
 */
#define _GNU_SOURCE
#include <plexus/plexus.h>

#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <signal.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define TOPIC_SIZE 4194304u
#define FINAL_TAG 0x5A5A5A5Au
#define PAYLOAD_MAGIC 0x504C5732u

static void sleep_ms(long ms)
{
    struct timespec ts;

    ts.tv_sec = ms / 1000;
    ts.tv_nsec = (ms % 1000) * 1000000L;
    nanosleep(&ts, NULL);
}

static int fail(const char *what)
{
    fprintf(stderr, "FAIL: %s\n", what);
    return 1;
}

typedef struct rx_state_s {
    int got_final;
    int integrity_ok;
} rx_state_t;
static void on_msg(plx_msg_t *msg, void *user_data)
{
    rx_state_t *st = (rx_state_t *)user_data;
    uint32_t magic = 0, tag = 0;
    size_t i = 0;

    if (msg->len < 8u) {
        return;
    }
    memcpy(&magic, (const uint8_t *)msg->data, 4);
    memcpy(&tag, (const uint8_t *)msg->data + 4, 4);
    if (magic != PAYLOAD_MAGIC || tag != FINAL_TAG) {
        return;
    }
    st->got_final = 1;
    st->integrity_ok = 1;
    for (i = 8u; i < msg->len; i++) {
        if (((const uint8_t *)msg->data)[i] != (uint8_t)((tag + i) & 0xFFu)) {
            st->integrity_ok = 0;
        }
    }
}

static void child_subscriber_main(const char *topic, int id, int timeout_ms)
{
    plx_ctx_t *plx = NULL;
    rx_state_t st;
    int waited = 0;

    memset(&st, 0, sizeof(st));
    plx = plx_open(NULL);
    if (plx == NULL || plx_topic_init(plx, topic, TOPIC_SIZE) != PLX_OK) {
        _exit(3);
    }
    if (plx_subscribe(plx, topic, on_msg, &st) <= 0) {
        _exit(4);
    }
    printf("READY id=%d\n", id);
    fflush(stdout);
    while (waited < timeout_ms && !st.got_final) {
        (void)plx_poll(plx, 100); /* 子进程仅用于保持等待位，单轮超时或唤醒均可继续循环。 */
        waited += 100;
    }
    printf("SUB id=%d final=%d integrity=%d\n", id, st.got_final,
           st.integrity_ok);
    fflush(stdout);
    plx_close(plx);
    _exit(st.got_final && st.integrity_ok ? 0 : 6);
}

static int read_waiters(plx_ctx_t *plx, const char *topic, uint32_t *waiters)
{
    plx_topic_stats_t stats;

    stats.size = sizeof(stats);
    if (plx_topic_stats(plx, topic, &stats) != PLX_OK) {
        return -1;
    }
    *waiters = stats.waiters;
    return 0;
}

static int wait_waiters(plx_ctx_t *plx, const char *topic, uint32_t expect,
                        long timeout_ms)
{
    uint32_t waiters = 0u;
    long waited = 0;

    while (waited < timeout_ms) {
        if (read_waiters(plx, topic, &waiters) == 0 && waiters == expect) {
            return 1;
        }
        sleep_ms(20);
        waited += 20;
    }
    (void)read_waiters(plx, topic, &waiters); /* 尽力读取诊断值，后续断言由 wait_waiters 负责。 */
    fprintf(stderr, "waiters=%u expect=%u\n", waiters, expect);
    return 0;
}

static int spawn_subscriber(const char *topic, int id, int timeout_ms)
{
    pid_t pid = fork();

    if (pid == 0) {
        child_subscriber_main(topic, id, timeout_ms);
    }
    return (int)pid;
}

/* ---- 阶段二复审补充用例：双 topic 位图、回调重入、并发 poll ---- */

static plx_ctx_t *s_reentry_ctx = NULL;
static int s_reentry_rv = 99;

static void on_msg_reentry(plx_msg_t *msg, void *user_data)
{
    (void)msg; /* 回调签名要求参数，本用例仅验证重入行为。 */
    (void)user_data; /* 回调签名要求参数，本用例不使用用户数据。 */
    s_reentry_rv = plx_poll(s_reentry_ctx, 0);
}

static void publish_final(plx_ctx_t *plx, const char *topic)
{
    uint8_t payload[64];
    uint32_t magic = PAYLOAD_MAGIC;
    uint32_t tag = FINAL_TAG;
    size_t i = 0;

    memcpy(payload, &magic, 4);
    memcpy(payload + 4, &tag, 4);
    for (i = 8u; i < sizeof(payload); i++) {
        payload[i] = (uint8_t)((tag + i) & 0xFFu);
    }
    (void)plx_pub(plx, topic, payload, sizeof(payload)); /* 仅作尽力唤醒，成功与否由外层轮询判定。 */
}

/* 双 topic：两个去重 ring 必须各自置位，仅发布非首个 topic 也要立即唤醒，全部归零。 */
static int case_dual(const char *topic)
{
    char second[PLX_MAX_TOPIC + 8u];
    plx_ctx_t *plx = NULL;
    rx_state_t st;
    pid_t child = 0;
    int status = 0;
    plx_ctx_t *pub = NULL;
    plx_topic_stats_t stats_a;
    plx_topic_stats_t stats_b;
    plx_topic_stats_t sa;
    plx_topic_stats_t sb;
    int st_child = 0;

    memset(&st, 0, sizeof(st));
    snprintf(second, sizeof(second), "%s.b", topic);
    plx = plx_open(NULL);
    if (plx == NULL || plx_topic_init(plx, topic, TOPIC_SIZE) != PLX_OK ||
        plx_topic_init(plx, second, TOPIC_SIZE) != PLX_OK) {
        return fail("open/topic_init");
    }
    if (plx_subscribe(plx, topic, on_msg, &st) <= 0 ||
        plx_subscribe(plx, second, on_msg, &st) <= 0) {
        return fail("subscribe two topics");
    }
    memset(&stats_a, 0, sizeof(stats_a));
    memset(&stats_b, 0, sizeof(stats_b));
    memset(&sa, 0, sizeof(sa));
    memset(&sb, 0, sizeof(sb));
    child = fork();
    if (child == 0) {
        pub = plx_open(NULL);
        if (pub == NULL || plx_topic_init(pub, topic, TOPIC_SIZE) != PLX_OK ||
            plx_topic_init(pub, second, TOPIC_SIZE) != PLX_OK) {
            _exit(3);
        }
        sleep_ms(300);
        stats_a.size = sizeof(stats_a);
        stats_b.size = sizeof(stats_b);
        if (plx_topic_stats(pub, topic, &stats_a) != PLX_OK ||
            plx_topic_stats(pub, second, &stats_b) != PLX_OK) {
            _exit(4);
        }
        if (stats_a.waiters != 1u || stats_b.waiters != 1u) {
            fprintf(stderr, "waiters a=%u b=%u\n", stats_a.waiters, stats_b.waiters);
            _exit(5);
        }
        publish_final(pub, second);
        _exit(0);
    }
    if (plx_poll(plx, 5000) != 1 || !st.got_final) {
        sa.size = sizeof(sa);
        sb.size = sizeof(sb);
        (void)plx_topic_stats(plx, topic, &sa); /* 失败诊断尽力采集，不覆盖主断言。 */
        (void)plx_topic_stats(plx, second, &sb); /* 失败诊断尽力采集，不覆盖主断言。 */
        (void)waitpid(child, &st_child, WNOHANG); /* 失败诊断尽力采集子进程状态。 */
        fprintf(stderr, "diag: final=%d waiters_a=%u waiters_b=%u child=%d "
                "pub_a=%llu pub_b=%llu\n", st.got_final, sa.waiters, sb.waiters,
                st_child, (unsigned long long)sa.publishes,
                (unsigned long long)sb.publishes);
        return fail("publish to non-first topic must wake the waiter");
    }
    if (waitpid(child, &status, 0) != child || !WIFEXITED(status) ||
        WEXITSTATUS(status) != 0) {
        fprintf(stderr, "child status=%d\n", status);
        return fail("both topics must show one waiter while blocked");
    }
    if (!wait_waiters(plx, topic, 0u, 3000) ||
        !wait_waiters(plx, second, 0u, 3000)) {
        return fail("all topic waiters must return to zero");
    }
    printf("dual ok: both_topics_waiters=1 final_received=1 all_zero=1\n");
    plx_close(plx);
    return 0;
}

/* 回调内重入 poll 必须被拒绝。 */
static int case_reentry(const char *topic)
{
    plx_ctx_t *plx = NULL;
    int rv = 0;

    plx = plx_open(NULL);
    if (plx == NULL || plx_topic_init(plx, topic, TOPIC_SIZE) != PLX_OK) {
        return fail("open/topic_init");
    }
    s_reentry_ctx = plx;
    s_reentry_rv = 99;
    if (plx_subscribe(plx, topic, on_msg_reentry, NULL) <= 0) {
        return fail("subscribe");
    }
    publish_final(plx, topic);
    rv = plx_poll(plx, 1000);
    if (rv != 1) {
        return fail("outer poll must deliver");
    }
    if (s_reentry_rv != PLX_ERR_BUSY) {
        fprintf(stderr, "inner rv=%d\n", s_reentry_rv);
        return fail("re-entrant poll must be rejected");
    }
    printf("reentry ok: inner_rv=%d\n", s_reentry_rv);
    plx_close(plx);
    return 0;
}

typedef struct thread_arg_s {
    plx_ctx_t *plx;
    const char *topic;
    int rv;
    int done;
} thread_arg_t;

static void *poll_thread(void *arg)
{
    thread_arg_t *ta = (thread_arg_t *)arg;

    ta->rv = plx_poll(ta->plx, 3000);
    ta->done = 1;
    return NULL;
}

/* 并发 poll 必须被拒绝，且不能撤销另一个等待者的唤醒。 */
static int case_concurrent(const char *topic)
{
    plx_ctx_t *plx = NULL;
    rx_state_t st;
    thread_arg_t ta;
    pthread_t thread;
    int rv = 0;

    memset(&st, 0, sizeof(st));
    memset(&ta, 0, sizeof(ta));
    plx = plx_open(NULL);
    if (plx == NULL || plx_topic_init(plx, topic, TOPIC_SIZE) != PLX_OK ||
        plx_subscribe(plx, topic, on_msg, &st) <= 0) {
        return fail("open/init/subscribe");
    }
    ta.plx = plx;
    ta.topic = topic;
    if (pthread_create(&thread, NULL, poll_thread, &ta) != 0) {
        return fail("pthread_create");
    }
    sleep_ms(300);
    rv = plx_poll(plx, 0);
    if (rv != PLX_ERR_BUSY) {
        fprintf(stderr, "concurrent rv=%d\n", rv);
        (void)pthread_join(thread, NULL); /* 线程收尾不改变已获得的测试结果。 */
        return fail("concurrent poll must be rejected");
    }
    publish_final(plx, topic);
    (void)pthread_join(thread, NULL); /* 线程收尾不改变已获得的测试结果。 */
    if (ta.rv != 1 || !st.got_final) {
        fprintf(stderr, "thread rv=%d final=%d\n", ta.rv, st.got_final);
        return fail("blocked poll must still be woken by publish");
    }
    printf("concurrent ok: second_poll=%d blocked_poll=%d final=1\n", rv, ta.rv);
    plx_close(plx);
    return 0;
}

/* 同一连接的两个等待位都要清理；无其他引用的区域必须可重新申请。 */
static int case_disconnect_dual(const char *topic)
{
    char second[PLX_MAX_TOPIC + 1u];
    char private_topic[PLX_MAX_TOPIC + 1u];
    plx_ctx_t *ctx = NULL;
    rx_state_t rx = {0};
    pid_t child = -1;
    int child_status = 0;
    int init_result = PLX_ERR_INVAL;
    long attempt = 0;
    int result = 1;

    if (strlen(topic) > PLX_MAX_TOPIC - 2u) {
        return fail("test topic too long");
    }
    (void)snprintf(second, sizeof(second), "%s.b", topic);
    (void)snprintf(private_topic, sizeof(private_topic), "%s.c", topic);
    child = fork(); /* fork before open; the child must not inherit a control fd */
    if (child < 0) {
        return fail("fork");
    }
    if (child == 0) {
        ctx = plx_open(NULL);
        if (ctx == NULL || plx_topic_init(ctx, topic, TOPIC_SIZE) != PLX_OK ||
            plx_topic_init(ctx, second, TOPIC_SIZE) != PLX_OK ||
            plx_topic_init(ctx, private_topic, TOPIC_SIZE) != PLX_OK ||
            plx_subscribe(ctx, topic, on_msg, &rx) <= 0 ||
            plx_subscribe(ctx, second, on_msg, &rx) <= 0) {
            _exit(3);
        }
        (void)plx_poll(ctx, -1);
        _exit(4);
    }
    ctx = plx_open(NULL);
    if (ctx == NULL || plx_topic_init(ctx, topic, TOPIC_SIZE) != PLX_OK ||
        plx_topic_init(ctx, second, TOPIC_SIZE) != PLX_OK ||
        !wait_waiters(ctx, topic, 1u, 3000) || !wait_waiters(ctx, second, 1u, 3000)) {
        (void)fail("both topics must have the child's waiter bit");
        goto out;
    }
    if (kill(child, SIGKILL) != 0 || waitpid(child, &child_status, 0) != child) {
        (void)fail("kill/reap waiting child");
        goto out;
    }
    child = -1;
    if (!WIFSIGNALED(child_status) || WTERMSIG(child_status) != SIGKILL ||
        !wait_waiters(ctx, topic, 0u, 3000) || !wait_waiters(ctx, second, 0u, 3000)) {
        (void)fail("disconnect must clear both waiter bits");
        goto out;
    }
    /* The last topic may be processed just after the two waiter bits are cleared. */
    for (attempt = 0; attempt < 150; attempt++) {
        init_result = plx_topic_init(ctx, private_topic, TOPIC_SIZE + 4096u);
        if (init_result != PLX_ERR_INVAL) {
            break;
        }
        sleep_ms(20);
    }
    if (init_result != PLX_OK) {
        (void)fail("disconnect must release the child-only topic");
        goto out;
    }
    printf("disconnect_dual ok: both waiter bits cleared, child-only topic released\n");
    result = 0;

out:
    if (child > 0) {
        (void)kill(child, SIGKILL);
        (void)waitpid(child, NULL, 0);
    }
    plx_close(ctx);
    return result;
}

static int case_main(const char *topic, int total)
{
    plx_ctx_t *plx = NULL;
    uint8_t payload[64];
    uint32_t magic = PAYLOAD_MAGIC;
    uint32_t tag = FINAL_TAG;
    int pids[64];
    int replacements[64];
    int killed = 0;
    int index = 0;
    int status = 0;
    size_t i = 0;
    int rc = 1;

    if (total < 4 || total > 32 || total % 2 != 0) {
        return fail("subscribers must be an even number in 4..32");
    }
    killed = total / 2;

    plx = plx_open(NULL);
    if (plx == NULL || plx_topic_init(plx, topic, TOPIC_SIZE) != PLX_OK) {
        return fail("open/topic_init");
    }
    for (index = 0; index < total; index++) {
        pids[index] = spawn_subscriber(topic, index, 20000);
    }
    sleep_ms(300);
    if (!wait_waiters(plx, topic, (uint32_t)total, 5000)) {
        return fail("all subscribers must register as waiters");
    }
    for (index = 0; index < killed; index++) {
        (void)kill((pid_t)pids[index], SIGKILL); /* 清理测试子进程，不覆盖主判定。 */
        (void)waitpid((pid_t)pids[index], &status, 0); /* 回收测试子进程，不覆盖主判定。 */
    }
    if (!wait_waiters(plx, topic, (uint32_t)(total - killed), 5000)) {
        return fail("killed subscribers must release their waiter bits");
    }
    for (index = 0; index < killed; index++) {
        replacements[index] = spawn_subscriber(topic, 100 + index, 20000);
    }
    sleep_ms(300);
    if (!wait_waiters(plx, topic, (uint32_t)total, 5000)) {
        return fail("replacement subscribers must register as waiters");
    }
    memcpy(payload, &magic, 4);
    memcpy(payload + 4, &tag, 4);
    for (i = 8u; i < sizeof(payload); i++) {
        payload[i] = (uint8_t)((tag + i) & 0xFFu);
    }
    if (plx_pub(plx, topic, payload, sizeof(payload)) != PLX_OK) {
        return fail("publish final value");
    }
    for (index = killed; index < total; index++) {
        if (waitpid((pid_t)pids[index], &status, 0) != (pid_t)pids[index] ||
            !WIFEXITED(status) || WEXITSTATUS(status) != 0) {
            return fail("surviving subscriber must receive final value");
        }
    }
    for (index = 0; index < killed; index++) {
        if (waitpid((pid_t)replacements[index], &status, 0) !=
            (pid_t)replacements[index] || !WIFEXITED(status) ||
            WEXITSTATUS(status) != 0) {
            return fail("replacement subscriber must receive final value");
        }
    }
    if (!wait_waiters(plx, topic, 0u, 5000)) {
        return fail("waiters must drop to zero with publisher still connected");
    }
    printf("waiters ok: total=%d killed=%d replacements=%d final_waiters=0\n",
           total, killed, killed);
    rc = 0;
    plx_close(plx);
    return rc;
}

/*
 * 功能：等待位图回归测试入口。
 * 入参 argc：命令行参数个数。
 * 入参 argv：命令行参数数组，包含 topic 与订阅者数量。
 * 返回值：0 表示通过；1 表示断言失败；2 表示用法错误。
 */
int main(int argc, char **argv)
{
    const char *case_name = "waiters";
    int total = 8;

    if (argc < 2) {
        fprintf(stderr, "usage: %s <topic> [case] [subscribers]\n", argv[0]);
        return 2;
    }
    if (argc > 2) {
        case_name = argv[2];
    }
    if (argc > 3) {
        total = atoi(argv[3]);
    }
    if (strcmp(case_name, "disconnect_dual") == 0) {
        return case_disconnect_dual(argv[1]);
    }
    if (strcmp(case_name, "dual") == 0) {
        return case_dual(argv[1]);
    }
    if (strcmp(case_name, "reentry") == 0) {
        return case_reentry(argv[1]);
    }
    if (strcmp(case_name, "concurrent") == 0) {
        return case_concurrent(argv[1]);
    }
    return case_main(argv[1], total);
}
