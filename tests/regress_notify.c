/*
 * 文件：regress_notify.c
 * 创建日期：2026-12-22
 * 功能：通知面回归（漏唤醒、统计不虚增、无订阅语义、业务错误后仍可用）。
 * 说明：依赖仅测试构建启用的停顿钩子；pre-wait 钩子把读者停在“已二次扫描、
 *       尚未进入 futex”，用于确定性复现“只做 FUTEX_WAKE 会丢唤醒”的竞态。
 * 用法：regress_notify <topic> <case> [daemon_path]
 *       singleton 用例必须传入测试 daemon 路径。
 * 退出码：0 通过，1 失败，2 用法错误。
 * 历史:
 *   2026-12-22 新增通知面回归测试。
 *   2026-12-28 按新版 doc/coding-standards.md 统一结构体标签、静态全局 s_ 前缀与注释。
 */
#define _GNU_SOURCE
#include "internal.h"
#include "shm_protocol.h"

#include <inttypes.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define TOPIC_SIZE 4194304u
#define PAYLOAD_MAGIC 0x504C4E31u
#define TAG_VALUE 0x0BADF00Du

typedef struct shared_s {
    volatile int initialized;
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

/* 子进程写者：在“已切换 active_idx、尚未递增门铃”处暂停，等待被杀死。 */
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
 * 读者停在 pre-wait；写者死在“已提交、未敲门铃”；daemon 处理完断连后放行读者，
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
    if (stats.publishes != 0u || stats.wakes != 0u || stats.notifications != 0u) {
        fprintf(stderr, "publishes=%" PRIu64 " wakes=%" PRIu64 " notifications=%" PRIu64 "\n",
                stats.publishes, stats.wakes, stats.notifications);
        return fail("fallback wake must not inflate publish or direct wake statistics");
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

/* 业务错误须由 daemon 返回；使用两个客户端，避免命中本地 topic 缓存。 */
static int case_business_error(const char *topic)
{
    plx_ctx_t *plx = NULL;
    rx_state_t rx;
    uint8_t signal_byte = 1u;
    int ready[2];
    pid_t child = -1;
    int status = 0;
    int rc = 1;

    memset(&rx, 0, sizeof(rx));
    if (pipe(ready) != 0) {
        return fail("business error pipe");
    }
    child = fork();
    if (child == 0) {
        uint8_t payload[64];
        int rv = 0;

        (void)close(ready[1]);
        if (read(ready[0], &signal_byte, 1u) != 1) {
            _exit(fail("wait for topic owner"));
        }
        (void)close(ready[0]);
        plx = plx_open(NULL);
        if (plx == NULL) {
            _exit(fail("open conflicting client"));
        }
        rv = plx_topic_init(plx, topic, TOPIC_SIZE / 2u);
        if (rv != PLX_ERR_INVAL) {
            fprintf(stderr, "conflicting request rv=%d\n", rv);
            _exit(fail("daemon must return PLX_ERR_INVAL"));
        }
        if (plx_topic_init(plx, topic, TOPIC_SIZE) != PLX_OK) {
            _exit(fail("daemon must accept valid request on the same connection"));
        }
        build_payload(payload, sizeof(payload));
        if (plx_pub(plx, topic, payload, sizeof(payload)) != PLX_OK) {
            _exit(fail("publish must still work after business error"));
        }
        plx_close(plx);
        _exit(0);
    }
    (void)close(ready[0]);
    if (child < 0) {
        (void)close(ready[1]);
        return fail("business error fork");
    }
    plx = plx_open(NULL);
    if (plx == NULL || plx_topic_init(plx, topic, TOPIC_SIZE) != PLX_OK ||
        plx_subscribe(plx, topic, on_msg, &rx) <= 0 ||
        write(ready[1], &signal_byte, 1u) != 1) {
        (void)fail("initialize and subscribe topic owner");
    } else {
        rc = 0;
    }
    (void)close(ready[1]);
    if (waitpid(child, &status, 0) != child || !WIFEXITED(status) ||
        WEXITSTATUS(status) != 0) {
        rc = fail("conflicting client did not recover");
    }
    if (rc == 0 && (plx_poll(plx, 1000) != 1 || !rx.got ||
                    !rx.integrity_ok || rx.tag != TAG_VALUE)) {
        rc = fail("topic owner must receive after business error");
    }
    if (plx != NULL) {
        plx_close(plx);
    }
    if (rc == 0) {
        printf("business_error ok: daemon rejected conflicting client; retry delivered\n");
    }
    return rc;
}

/* 直接发控制帧，确保同一连接的重复请求不会被库的本地缓存吸收。 */
static int open_control_socket(void)
{
    struct sockaddr_un address;
    int n = 0;
    int fd = -1;
    int rv = 0;

    memset(&address, 0, sizeof(address));
    address.sun_family = AF_UNIX;
    n = snprintf(address.sun_path, sizeof(address.sun_path), PLXD_SOCKET_PATH_FORMAT,
                 (unsigned long)getuid());
    if (n < 0 || (size_t)n >= sizeof(address.sun_path)) {
        goto out;
    }
    fd = socket(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0);
    if (fd < 0) {
        goto out;
    }
    rv = connect(fd, (struct sockaddr *)&address, sizeof(address));
    if (rv != 0) {
        (void)close(fd); /* 保留连接失败。 */
        fd = -1;
    }
out:
    return fd;
}

static bool request_control_topic(int fd, const char *topic, uint64_t bytes,
                                  plxd_init_response_t *response)
{
    plxd_init_request_t request;
    ssize_t size = 0;
    bool received = false;

    memset(&request, 0, sizeof(request));
    request.magic = PLX_SHM_PROTOCOL_MAGIC;
    request.version = PLX_SHM_PROTOCOL_VERSION;
    request.request_size = sizeof(request);
    request.operation = PLXD_OP_INIT_TOPIC;
    request.max_size = bytes;
    memcpy(request.topic, topic, strlen(topic) + 1u);
    size = send(fd, &request, sizeof(request), MSG_NOSIGNAL);
    if (size != (ssize_t)sizeof(request)) {
        goto out;
    }
    size = recv(fd, response, sizeof(*response), MSG_TRUNC);
    received = size == (ssize_t)sizeof(*response) &&
               response->magic == PLX_SHM_PROTOCOL_MAGIC &&
               response->version == PLX_SHM_PROTOCOL_VERSION &&
               response->response_size == sizeof(*response);
out:
    return received;
}

/* 在协议层测试重复登记、连接限额和回收，避免本地缓存遮住引用计数错误。 */
static int case_topic_registration(const char *topic)
{
    enum { SESSION_TOPICS = 1024, RETRY_LIMIT = 100 };
    char name[PLX_MAX_TOPIC + 1u];
    char other[PLX_MAX_TOPIC + 1u];
    plxd_init_response_t initial;
    plxd_init_response_t response;
    size_t index = 0u;
    uint64_t bytes = PLX_SHM_MIN_REGION_SIZE;
    int owner = -1;
    int observer = -1;
    int result = 1;
    bool received = false;

    if (strlen(topic) > PLX_MAX_TOPIC - 8u) {
        goto out;
    }
    owner = open_control_socket();
    observer = open_control_socket();
    if (owner < 0 || observer < 0) {
        goto out;
    }
    received = request_control_topic(owner, topic, bytes, &initial);
    if (!received || initial.status != PLX_OK) {
        goto out;
    }
    for (index = 1u; index < SESSION_TOPICS; index++) {
        (void)snprintf(name, sizeof(name), "%s.%zu", topic, index);
        received = request_control_topic(owner, name, bytes, &response);
        if (!received || response.status != PLX_OK) {
            goto out;
        }
    }
    (void)snprintf(other, sizeof(other), "%s.other", topic);
    received = request_control_topic(observer, other, bytes, &response);
    if (!received || response.status != PLX_OK) {
        goto out;
    }
    received = request_control_topic(owner, topic, bytes, &response);
    if (!received || response.status != PLX_OK || response.offset != initial.offset ||
        response.region_size != initial.region_size || response.capacity != initial.capacity) {
        goto out;
    }
    received = request_control_topic(owner, other, bytes, &response);
    if (!received || response.status != PLX_ERR_LIMIT) {
        goto out;
    }
    (void)snprintf(name, sizeof(name), "%s.extra", topic);
    received = request_control_topic(owner, name, bytes, &response);
    if (!received || response.status != PLX_ERR_LIMIT) {
        goto out;
    }
    (void)close(owner); /* 等待 daemon 串行处理断连，见下方请求重试。 */
    owner = -1;
    for (index = 0u; index < RETRY_LIMIT; index++) {
        received = request_control_topic(observer, topic, bytes + 1u, &response);
        if (!received || response.status != PLX_ERR_INVAL) {
            break;
        }
        sleep_ms(10);
    }
    if (!received || response.status != PLX_OK) {
        goto out;
    }
    printf("topic_registration ok: full session duplicate/limit, no leaked reference\n");
    result = 0;

out:
    if (owner >= 0) {
        (void)close(owner); /* 清理不覆盖断言结果。 */
    }
    if (observer >= 0) {
        (void)close(observer); /* 清理不覆盖断言结果。 */
    }
    if (result != 0) {
        (void)fail("topic registration contract");
    }
    return result;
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
    stats.size = sizeof(stats);
    if (plx_topic_stats(plx, topic, &stats) != PLX_OK || stats.waiters != 0u) {
        return fail("waiter bit must be cleared after timeout");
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

/* 同 topic 多订阅的 cursor 独立；退订只释放指定节点。 */
static int case_subscription_siblings(const char *topic)
{
    plx_ctx_t *ctx = NULL;
    plx_sub_id_t a = 0;
    plx_sub_id_t b = 0;
    plx_sub_id_t c = 0;
    rx_state_t first = {0};
    rx_state_t second = {0};
    rx_state_t third = {0};
    uint8_t payload[64];
    int result = 1;

    ctx = plx_open(NULL);
    if (ctx == NULL || plx_topic_init(ctx, topic, TOPIC_SIZE) != PLX_OK) {
        (void)fail("open/topic_init");
        goto out;
    }
    a = plx_subscribe(ctx, topic, on_msg, &first);
    b = plx_subscribe(ctx, topic, on_msg, &second);
    build_payload_tag(payload, sizeof(payload), 1u);
    if (a <= 0 || b <= a || plx_pub(ctx, topic, payload, sizeof(payload)) != PLX_OK ||
        plx_poll(ctx, 0) != 1 || first.tag != 1u || second.tag != 1u ||
        !first.integrity_ok || !second.integrity_ok) {
        (void)fail("both subscriptions must independently see the first sample");
        goto out;
    }
    if (plx_unsubscribe(ctx, a) != PLX_OK || plx_unsubscribe(ctx, a) != PLX_ERR_NOTFOUND) {
        (void)fail("removed subscription id must not be found");
        goto out;
    }
    build_payload_tag(payload, sizeof(payload), 2u);
    if (plx_pub(ctx, topic, payload, sizeof(payload)) != PLX_OK) {
        (void)fail("publish between subscriptions");
        goto out;
    }
    c = plx_subscribe(ctx, topic, on_msg, &third);
    if (c <= b || plx_poll(ctx, 0) != 1 || first.tag != 1u || second.tag != 2u || third.got) {
        (void)fail("existing subscription must see pending sample, new one must skip it");
        goto out;
    }
    build_payload_tag(payload, sizeof(payload), 3u);
    if (plx_pub(ctx, topic, payload, sizeof(payload)) != PLX_OK || plx_poll(ctx, 0) != 1 ||
        first.tag != 1u || second.tag != 3u || third.tag != 3u ||
        !second.integrity_ok || !third.integrity_ok) {
        (void)fail("remaining subscriptions must both see the new sample");
        goto out;
    }
    printf("subscription_siblings ok: independent cursors and selective unsubscribe\n");
    result = 0;

out:
    plx_close(ctx); /* 成功路径保留两个订阅，覆盖 close 批量释放。 */
    return result;
}

/* 慢读跨过多次槽轮换，退订重订时不读历史。 */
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

/* 重复启动必须拒绝，并保留当前 daemon 的资源。 */
static int case_singleton(const char *topic, const char *daemon_path)
{
    char lock_path[128];
    struct stat before;
    struct stat after;
    pid_t child = -1;
    int status = 0;
    int n = 0;

    n = snprintf(lock_path, sizeof(lock_path), PLXD_LOCK_PATH_FORMAT,
                 (unsigned long)getuid());
    if (n < 0 || (size_t)n >= sizeof(lock_path) || stat(lock_path, &before) != 0) {
        return fail("running daemon lock missing");
    }
    child = fork();
    if (child < 0) {
        return fail("singleton fork");
    }
    if (child == 0) {
        execl(daemon_path, daemon_path, (char *)NULL);
        _exit(127);
    }
    if (waitpid(child, &status, 0) != child || !WIFEXITED(status) ||
        WEXITSTATUS(status) != 1) {
        return fail("second daemon must reject startup");
    }
    if (stat(lock_path, &after) != 0 || before.st_dev != after.st_dev ||
        before.st_ino != after.st_ino) {
        return fail("second daemon removed or replaced the running lock");
    }
    /* 新客户端仍应能连接、映射 arena，并使用新 topic。 */
    if (case_poll_return(topic) != 0) {
        return fail("first daemon must remain available after duplicate startup");
    }
    printf("singleton ok: duplicate rejected; original lock and data plane intact\n");
    return 0;
}

static void direct_reader(const char *topic)
{
    plx_ctx_t *plx = NULL;
    rx_state_t rx;
    int rv = 0;

    memset(&rx, 0, sizeof(rx));
    plx = plx_open(NULL);
    if (plx == NULL || plx_topic_init(plx, topic, TOPIC_SIZE) != PLX_OK ||
        plx_subscribe(plx, topic, on_msg, &rx) <= 0) {
        _exit(fail("direct reader init"));
    }
    plx_test_hook = test_hook;
    rv = plx_poll(plx, 5000);
    plx_close(plx);
    if (rv != 1 || !rx.got || !rx.integrity_ok || rx.tag != TAG_VALUE) {
        _exit(fail("direct reader did not receive the published payload"));
    }
    _exit(0);
}

typedef struct direct_writer_s {
    plx_ctx_t *plx;
    const char *topic;
    int result;
} direct_writer_t;

static void *direct_writer(void *arg)
{
    direct_writer_t *writer = arg;
    uint8_t payload[64];

    build_payload_tag(payload, sizeof(payload), TAG_VALUE - 1u);
    writer->result = plx_pub(writer->plx, writer->topic, payload, sizeof(payload));
    return NULL;
}

/* 第一次发布已经递增门铃；读者在两次发布之间登记，并保持在 futex 入口。 */
static int case_direct_waiter(const char *topic)
{
    shared_t *reader_gate = NULL;
    plx_ctx_t *plx = NULL;
    pthread_t writer_thread;
    pid_t reader = -1;
    plx_topic_stats_t stats;
    uint64_t first_wakes = 0u;
    uint8_t payload[64];
    int status = 0;
    int result = 1;
    bool writer_started = false;
    direct_writer_t writer = {NULL, topic, PLX_ERR_IO};

    reader_gate = make_shared();
    s_shared = make_shared();
    if (reader_gate == NULL || s_shared == NULL) {
        goto out;
    }
    reader_gate->stage = PLX_TEST_STAGE_PRE_WAIT;
    reader_gate->armed = 1;
    s_shared->stage = PLX_TEST_STAGE_DIRECT_DOORBELL;
    s_shared->armed = 1;
    reader = fork();
    if (reader == 0) {
        s_shared = reader_gate;
        /* 在第一个样本成为 active 后才订阅，避免收到第一个样本。 */
        if (!wait_flag(&s_shared->initialized, 5000)) {
            _exit(3);
        }
        direct_reader(topic);
    }
    if (reader < 0) {
        goto out;
    }
    plx = plx_open(NULL);
    if (plx == NULL || plx_topic_init(plx, topic, TOPIC_SIZE) != PLX_OK) {
        goto out;
    }
    writer.plx = plx;
    plx_test_hook = test_hook;
    if (pthread_create(&writer_thread, NULL, direct_writer, &writer) != 0) {
        goto out;
    }
    writer_started = true;
    if (!wait_flag(&s_shared->paused, 5000)) {
        goto out;
    }
    __atomic_store_n(&reader_gate->initialized, 1, __ATOMIC_SEQ_CST);
    if (!wait_flag(&reader_gate->paused, 5000)) {
        goto out;
    }
    __atomic_store_n(&s_shared->released, 1, __ATOMIC_SEQ_CST);
    if (pthread_join(writer_thread, NULL) != 0) {
        goto out;
    }
    writer_started = false;
    plx_test_hook = NULL;
    stats.size = sizeof(stats);
    if (writer.result != PLX_OK || plx_topic_stats(plx, topic, &stats) != PLX_OK ||
        stats.wakes != 1u || stats.notifications != stats.wakes ||
        stats.waiters != 1u) {
        goto out;
    }
    first_wakes = stats.wakes;
    build_payload(payload, sizeof(payload));
    if (plx_pub(plx, topic, payload, sizeof(payload)) != PLX_OK ||
        plx_topic_stats(plx, topic, &stats) != PLX_OK ||
        stats.wakes != first_wakes + 1u || stats.notifications != stats.wakes) {
        goto out;
    }
    __atomic_store_n(&reader_gate->released, 1, __ATOMIC_SEQ_CST);
    if (waitpid(reader, &status, 0) != reader) {
        goto out;
    }
    reader = -1;
    if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) {
        goto out;
    }
    printf("direct_waiter ok: both publishes observed the enrolled reader\n");
    result = 0;

out:
    if (writer_started) {
        __atomic_store_n(&s_shared->released, 1, __ATOMIC_SEQ_CST);
        (void)pthread_join(writer_thread, NULL);
    }
    if (reader > 0) {
        (void)kill(reader, SIGKILL);
        (void)waitpid(reader, NULL, 0);
    }
    plx_test_hook = NULL;
    plx_close(plx);
    if (reader_gate != NULL) {
        (void)munmap(reader_gate, sizeof(*reader_gate));
    }
    if (s_shared != NULL) {
        (void)munmap(s_shared, sizeof(*s_shared));
        s_shared = NULL;
    }
    return result == 0 ? 0 : fail("first direct wake must not erase the reader registration");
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
        fprintf(stderr, "usage: %s <topic> <case> [daemon_path]\n", argv[0]);
        return 2;
    }
    if (strcmp(argv[2], "direct_waiter") == 0) {
        return case_direct_waiter(argv[1]);
    }
    if (argc == 4 && strcmp(argv[2], "singleton") == 0) {
        return case_singleton(argv[1], argv[3]);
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
    if (strcmp(argv[2], "topic_registration") == 0) {
        return case_topic_registration(argv[1]);
    }
    if (strcmp(argv[2], "timeout") == 0) {
        return case_timeout(argv[1]);
    }
    if (strcmp(argv[2], "poll_return") == 0) {
        return case_poll_return(argv[1]);
    }
    if (strcmp(argv[2], "subscription_siblings") == 0) {
        return case_subscription_siblings(argv[1]);
    }
    if (strcmp(argv[2], "slow_resubscribe") == 0) {
        return case_slow_resubscribe(argv[1]);
    }
    fprintf(stderr, "unknown case %s\n", argv[2]);
    return 2;
}
