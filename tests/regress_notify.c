/*
 * 文件：regress_notify.c
 * 创建日期：2026-12-22
 * 功能：通知面回归（漏唤醒、统计不虚增、无订阅语义、业务错误后仍可用）。
 * 说明：依赖仅测试构建启用的停顿钩子；pre-wait 钩子把读者停在“已二次扫描、
 *       尚未进入 futex”，用于确定性复现“只做 FUTEX_WAKE 会丢唤醒”的竞态。
 * 用法：regress_notify <topic> <case>
 *       case: missed_wake | no_topic | business_error
 * 退出码：0 通过，1 失败，2 用法错误。
 * 历史:
 *   2026-12-22 新增通知面回归测试。
 *   2026-12-28 按新版 doc/coding-standards.md 统一结构体标签、静态全局 s_ 前缀与注释。
 */
#define _GNU_SOURCE
#include "internal.h"

#include <inttypes.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define TOPIC_SIZE 4194304u
#define PAYLOAD_MAGIC 0x504C4E31u
#define TAG_VALUE 0x0BADF00Du

typedef struct shared_s {
    volatile int armed;
    volatile int stage;
    volatile int armed_once;
    volatile int paused;
    volatile int released;
} shared_t;

typedef struct rx_state_s {
    int got;
    uint32_t tag;
    int integrity_ok;
} rx_state_t;

static shared_t *s_shared = NULL;
static plx_ctx_t *s_reader_ctx = NULL;
static int s_reader_rv = -99;

static void sleep_ms(long ms)
{
    struct timespec ts;

    ts.tv_sec = ms / 1000;
    ts.tv_nsec = (ms % 1000) * 1000000L;
    nanosleep(&ts, NULL);
}

static uint64_t now_ns(void)
{
    struct timespec ts;

    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

static int fail(const char *what)
{
    fprintf(stderr, "FAIL: %s\n", what);
    return 1;
}

static void test_hook(int stage, uint64_t position)
{
    struct timespec ts;

    (void)position; /* 钩子签名要求传入位置，本用例仅按阶段停顿。 */
    if (s_shared == NULL || !s_shared->armed || stage != s_shared->stage) {
        return;
    }
    if (__sync_lock_test_and_set(&s_shared->armed_once, 1) != 0) {
        return;
    }
    __atomic_store_n(&s_shared->paused, 1, __ATOMIC_SEQ_CST);
    ts.tv_sec = 0;
    ts.tv_nsec = 1000000L;
    while (!__atomic_load_n(&s_shared->released, __ATOMIC_SEQ_CST)) {
        nanosleep(&ts, NULL);
    }
}

static void on_msg(plx_msg_t *msg, void *user_data)
{
    rx_state_t *st = (rx_state_t *)user_data;
    uint32_t magic = 0, tag = 0;
    size_t i = 0;

    if (msg->len < 8u) {
        st->integrity_ok = 0;
        return;
    }
    memcpy(&magic, (const uint8_t *)msg->data, 4);
    memcpy(&tag, (const uint8_t *)msg->data + 4, 4);
    if (magic != PAYLOAD_MAGIC) {
        st->integrity_ok = 0;
        return;
    }
    st->got = 1;
    st->tag = tag;
    st->integrity_ok = 1;
    for (i = 8u; i < msg->len; i++) {
        if (((const uint8_t *)msg->data)[i] != (uint8_t)((tag + i) & 0xFFu)) {
            st->integrity_ok = 0;
        }
    }
}

static void build_payload_tag(uint8_t *buf, size_t size, uint32_t tag)
{
    uint32_t magic = PAYLOAD_MAGIC;
    size_t i = 0;

    memcpy(buf, &magic, 4);
    memcpy(buf + 4, &tag, 4);
    for (i = 8u; i < size; i++) {
        buf[i] = (uint8_t)((tag + i) & 0xFFu);
    }
}

static void build_payload(uint8_t *buf, size_t size)
{
    build_payload_tag(buf, size, TAG_VALUE);
}

static shared_t *make_shared(void)
{
    shared_t *sh = mmap(NULL, sizeof(*sh), PROT_READ | PROT_WRITE,
                        MAP_SHARED | MAP_ANONYMOUS, -1, 0);

    if (sh != MAP_FAILED) {
        memset(sh, 0, sizeof(*sh));
    }
    return sh == MAP_FAILED ? NULL : sh;
}

static int wait_flag(volatile int *flag, long timeout_ms)
{
    long waited = 0;

    while (waited < timeout_ms) {
        if (__atomic_load_n(flag, __ATOMIC_SEQ_CST)) {
            return 1;
        }
        sleep_ms(10);
        waited += 10;
    }
    return 0;
}

/* 子进程写者：在“已推进 committed_pos、未置 dirty”处暂停，等待被杀死。 */
static void child_writer(const char *topic)
{
    plx_ctx_t *plx = plx_open(NULL);
    uint8_t payload[128];

    if (plx == NULL || plx_topic_init(plx, topic, TOPIC_SIZE) != PLX_OK) {
        _exit(3);
    }
    build_payload(payload, sizeof(payload));
    _exit(plx_pub(plx, topic, payload, sizeof(payload)) == PLX_OK ? 0 : 4);
}

static void *reader_thread(void *arg)
{
    (void)arg; /* 线程入口签名要求参数，本线程使用静态上下文。 */
    s_reader_rv = plx_poll(s_reader_ctx, -1);
    return NULL;
}

/*
 * 读者停在 pre-wait；写者死在“已推进、未置 dirty”；daemon 处理完断连后放行读者，
 * 即使没有下一次发布也必须收到，且 publishes 统计不得被兜底唤醒污染。
 */
static int case_missed_wake(const char *topic)
{
    plx_ctx_t *plx = NULL;
    rx_state_t rx;
    pthread_t thread;
    pid_t child = 0;
    int status = 0;
    plx_topic_stats_t stats;
    int rc = 1;

    memset(&rx, 0, sizeof(rx));
    s_shared = make_shared();
    if (s_shared == NULL) {
        return fail("shared mmap");
    }
    s_shared->armed = 1;
    s_shared->stage = PLX_TEST_STAGE_PRE_WAIT;
    plx_test_hook = test_hook;

    plx = plx_open(NULL);
    if (plx == NULL || plx_topic_init(plx, topic, TOPIC_SIZE) != PLX_OK ||
        plx_subscribe(plx, topic, on_msg, &rx) <= 0) {
        return fail("open/init/subscribe");
    }
    s_reader_ctx = plx;
    if (pthread_create(&thread, NULL, reader_thread, NULL) != 0) {
        return fail("pthread_create");
    }
    if (!wait_flag(&s_shared->paused, 5000)) {
        return fail("reader did not reach pre-wait pause");
    }
    /* 写者发布并在推进后暂停；此时读者已扫描过且尚未入睡。 */
    s_shared->armed_once = 0;
    s_shared->paused = 0;
    s_shared->stage = PLX_TEST_STAGE_COMMITTED;
    child = fork();
    if (child == 0) {
        child_writer(topic);
    }
    if (!wait_flag(&s_shared->paused, 5000)) {
        return fail("writer did not reach committed pause");
    }
    (void)kill(child, SIGKILL); /* 清理子进程，不覆盖主用例判定。 */
    (void)waitpid(child, &status, 0); /* 回收子进程，不覆盖主用例判定。 */
    /* 给 daemon 足够时间处理断连并完成兜底唤醒。 */
    sleep_ms(800);
    __atomic_store_n(&s_shared->released, 1, __ATOMIC_SEQ_CST);
    (void)pthread_join(thread, NULL); /* 线程收尾不改变已获得的测试结果。 */
    if (s_reader_rv != 1 || !rx.got || !rx.integrity_ok) {
        fprintf(stderr, "rv=%d got=%d integrity=%d\n", s_reader_rv, rx.got,
                rx.integrity_ok);
        return fail("reader must be woken by disconnect fallback");
    }
    stats.size = sizeof(stats);
    if (plx_topic_stats(plx, topic, &stats) != PLX_OK) {
        return fail("topic_stats");
    }
    if (stats.publishes != 0u) {
        fprintf(stderr, "publishes=%" PRIu64 "\n", stats.publishes);
        return fail("fallback wake must not inflate publishes");
    }
    printf("missed_wake ok: rv=%d got=1 publishes=%" PRIu64 "\n", s_reader_rv,
           stats.publishes);
    rc = 0;
    plx_close(plx);
    return rc;
}

/* 无订阅时 poll 的错误语义，以及订阅未初始化 topic 的错误语义。 */
static int case_no_topic(const char *topic)
{
    plx_ctx_t *plx = NULL;
    int rv = 0;

    plx = plx_open(NULL);
    if (plx == NULL) {
        return fail("open");
    }
    rv = plx_poll(plx, 100);
    if (rv != PLX_ERR_INVAL) {
        fprintf(stderr, "poll rv=%d\n", rv);
        return fail("poll without subscription must be PLX_ERR_INVAL");
    }
    rv = (int)plx_subscribe(plx, topic, on_msg, NULL);
    if (rv != PLX_ERR_NOTFOUND) {
        fprintf(stderr, "subscribe rv=%d\n", rv);
        return fail("subscribe on uninitialized topic must be NOTFOUND");
    }
    rv = plx_pub(plx, topic, "x", 1u);
    if (rv != PLX_ERR_NOTFOUND) {
        fprintf(stderr, "pub rv=%d\n", rv);
        return fail("publish on uninitialized topic must be NOTFOUND");
    }
    printf("no_topic ok: poll=%d subscribe=%d pub=%d\n", PLX_ERR_INVAL,
           PLX_ERR_NOTFOUND, PLX_ERR_NOTFOUND);
    plx_close(plx);
    return 0;
}

/* 业务错误（大小不一致）不得破坏连接：上下文仍可继续发布和订阅。 */
static int case_business_error(const char *topic)
{
    plx_ctx_t *plx = NULL;
    rx_state_t rx;
    uint8_t payload[64];
    int rv = 0;

    memset(&rx, 0, sizeof(rx));
    plx = plx_open(NULL);
    if (plx == NULL || plx_topic_init(plx, topic, TOPIC_SIZE) != PLX_OK) {
        return fail("open/topic_init");
    }
    rv = plx_topic_init(plx, topic, TOPIC_SIZE / 2u);
    if (rv != PLX_ERR_INVAL) {
        fprintf(stderr, "rv=%d\n", rv);
        return fail("size mismatch must be PLX_ERR_INVAL");
    }
    if (plx_subscribe(plx, topic, on_msg, &rx) <= 0) {
        return fail("context must stay usable after business error");
    }
    build_payload(payload, sizeof(payload));
    if (plx_pub(plx, topic, payload, sizeof(payload)) != PLX_OK) {
        return fail("publish must still work after business error");
    }
    if (plx_poll(plx, 1000) != 1 || !rx.got) {
        return fail("poll must deliver after business error");
    }
    printf("business_error ok: rv=%d delivered=1\n", rv);
    plx_close(plx);
    return 0;
}

/* 超时唤醒：300 ms 超时返回 0 且确实等待；发布后立即被唤醒；等待位归零。 */
static int case_timeout(const char *topic)
{
    plx_ctx_t *plx = NULL;
    rx_state_t rx;
    plx_topic_stats_t stats;
    uint64_t start = 0, elapsed_ms = 0;
    uint8_t payload[64];
    int rv = 0;

    memset(&rx, 0, sizeof(rx));
    plx = plx_open(NULL);
    if (plx == NULL || plx_topic_init(plx, topic, TOPIC_SIZE) != PLX_OK ||
        plx_subscribe(plx, topic, on_msg, &rx) <= 0) {
        return fail("open/init/subscribe");
    }
    start = now_ns();
    rv = plx_poll(plx, 300);
    elapsed_ms = (now_ns() - start) / 1000000ull;
    if (rv != 0) {
        fprintf(stderr, "rv=%d\n", rv);
        return fail("poll must time out with 0");
    }
    if (elapsed_ms < 250 || elapsed_ms > 2000) {
        fprintf(stderr, "elapsed_ms=%" PRIu64 "\n", elapsed_ms);
        return fail("timeout must actually wait about 300ms");
    }
    build_payload(payload, sizeof(payload));
    if (plx_pub(plx, topic, payload, sizeof(payload)) != PLX_OK) {
        return fail("publish");
    }
    start = now_ns();
    rv = plx_poll(plx, 5000);
    elapsed_ms = (now_ns() - start) / 1000000ull;
    if (rv != 1 || !rx.got || !rx.integrity_ok) {
        return fail("poll must wake on publish");
    }
    if (elapsed_ms > 2000) {
        fprintf(stderr, "wake_ms=%" PRIu64 "\n", elapsed_ms);
        return fail("wake must be prompt");
    }
    stats.size = sizeof(stats);
    if (plx_topic_stats(plx, topic, &stats) != PLX_OK || stats.waiters != 0u) {
        return fail("waiter bit must be cleared after wake");
    }
    printf("timeout ok: timeout_ms=%" PRIu64 " wake_ms=%" PRIu64 " waiters=0\n",
           (uint64_t)300, elapsed_ms);
    plx_close(plx);
    return 0;
}

/* 交付后必须立即返回：plx_poll(-1) 在已交付一条后不得继续阻塞。 */
static int case_poll_return(const char *topic)
{
    plx_ctx_t *plx = NULL;
    rx_state_t rx;
    uint8_t payload[64];
    uint64_t start = 0, elapsed_ms = 0;
    int rv = 0;

    memset(&rx, 0, sizeof(rx));
    plx = plx_open(NULL);
    if (plx == NULL || plx_topic_init(plx, topic, TOPIC_SIZE) != PLX_OK ||
        plx_subscribe(plx, topic, on_msg, &rx) <= 0) {
        return fail("open/init/subscribe");
    }
    build_payload(payload, sizeof(payload));
    if (plx_pub(plx, topic, payload, sizeof(payload)) != PLX_OK) {
        return fail("publish");
    }
    sleep_ms(300); /* 让 daemon 消费完 dirty，避免后续阻塞被唤醒救回。 */
    start = now_ns();
    rv = plx_poll(plx, -1);
    elapsed_ms = (now_ns() - start) / 1000000ull;
    if (rv != 1 || !rx.got) {
        fprintf(stderr, "rv=%d got=%d\n", rv, rx.got);
        return fail("poll(-1) must return after delivery");
    }
    if (elapsed_ms > 1000) {
        fprintf(stderr, "elapsed_ms=%" PRIu64 "\n", elapsed_ms);
        return fail("poll(-1) blocked after delivery");
    }
    printf("poll_return ok: rv=%d elapsed_ms=%" PRIu64 "\n", rv, elapsed_ms);
    plx_close(plx);
    return 0;
}

/* 慢读绕环 + 退订重订不读历史：依赖 4 KiB 页下 65536 区域约 15 个槽。 */
static int case_slow_resubscribe(const char *topic)
{
    plx_ctx_t *plx = NULL;
    rx_state_t rx;
    uint8_t payload[128];
    plx_sub_id_t sub = 0;
    uint32_t tag = 0;
    int i = 0;

    memset(&rx, 0, sizeof(rx));
    plx = plx_open(NULL);
    if (plx == NULL || plx_topic_init(plx, topic, 65536u) != PLX_OK) {
        return fail("open/topic_init");
    }
    sub = plx_subscribe(plx, topic, on_msg, &rx);
    if (sub <= 0) {
        return fail("subscribe");
    }
    for (i = 1; i <= 500; i++) {
        tag = 1000u + (uint32_t)i;
        build_payload_tag(payload, sizeof(payload), tag);
        if (plx_pub(plx, topic, payload, sizeof(payload)) != PLX_OK) {
            return fail("wrap publish");
        }
    }
    if (plx_poll(plx, 100) != 1 || rx.tag != tag || !rx.integrity_ok) {
        fprintf(stderr, "tag=%u expect=%u integrity=%d\n", rx.tag, tag,
                rx.integrity_ok);
        return fail("slow reader must get latest intact value");
    }
    if (plx_unsubscribe(plx, sub) != PLX_OK) {
        return fail("unsubscribe");
    }
    tag = 2000u;
    build_payload_tag(payload, sizeof(payload), tag);
    if (plx_pub(plx, topic, payload, sizeof(payload)) != PLX_OK) {
        return fail("publish after unsubscribe");
    }
    rx.got = 0;
    sub = plx_subscribe(plx, topic, on_msg, &rx);
    if (sub <= 0) {
        return fail("resubscribe");
    }
    if (plx_poll(plx, 0) != 0 || rx.got) {
        return fail("resubscription must not read history");
    }
    tag = 3000u;
    build_payload_tag(payload, sizeof(payload), tag);
    if (plx_pub(plx, topic, payload, sizeof(payload)) != PLX_OK) {
        return fail("publish after resubscribe");
    }
    if (plx_poll(plx, 1000) != 1 || rx.tag != tag || !rx.integrity_ok) {
        return fail("resubscription must receive new value");
    }
    printf("slow_resubscribe ok: last_tag=%u integrity=%d\n", rx.tag,
           rx.integrity_ok);
    plx_close(plx);
    return 0;
}

/*
 * 功能：通知面回归测试入口。
 * 入参 argc：命令行参数个数。
 * 入参 argv：命令行参数数组，包含 topic 与用例名。
 * 返回值：0 表示通过；1 表示断言失败；2 表示用法错误。
 */
int main(int argc, char **argv)
{
    if (argc < 3) {
        fprintf(stderr, "usage: %s <topic> <case>\n", argv[0]);
        return 2;
    }
    if (strcmp(argv[2], "missed_wake") == 0) {
        return case_missed_wake(argv[1]);
    }
    if (strcmp(argv[2], "no_topic") == 0) {
        return case_no_topic(argv[1]);
    }
    if (strcmp(argv[2], "business_error") == 0) {
        return case_business_error(argv[1]);
    }
    if (strcmp(argv[2], "timeout") == 0) {
        return case_timeout(argv[1]);
    }
    if (strcmp(argv[2], "poll_return") == 0) {
        return case_poll_return(argv[1]);
    }
    if (strcmp(argv[2], "slow_resubscribe") == 0) {
        return case_slow_resubscribe(argv[1]);
    }
    fprintf(stderr, "unknown case %s\n", argv[2]);
    return 2;
}
