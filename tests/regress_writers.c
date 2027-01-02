/*
 * 文件：regress_writers.c
 * 创建日期：2026-12-22
 * 功能：多写者安全回归（预留/提交分离、暂停写者、绕环覆盖、乱序完成、崩溃回收、长度边界）。
 * 说明：依赖仅测试构建启用的停顿钩子（PLX_TEST_HOOKS），由 tests/Makefile 打开。
 *       载荷格式：magic(4) tag(4) len(4) crc(4) + 由 tag 派生的确定性填充。
 * 用法：regress_writers <topic> <case>
 *       case: reserved_pause | out_of_order | kill_writer | lengths
 * 退出码：0 通过，1 失败，2 用法错误。
 * 历史:
 *   2026-12-22 新增多写者安全回归测试。
 *   2026-12-25 适配协议 v13（4 槽 SeqLock 池），扩展满槽回收与补推进用例。
 *   2026-12-28 按新版 doc/coding-standards.md 统一结构体标签、静态全局 s_ 前缀、消除阴影变量与补齐注释。
 */
#define _GNU_SOURCE
#include "internal.h"

#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define TOPIC_SIZE 65536u
#define SMALL_TOPIC_SIZE 20480u /* 旧版申请值，daemon 另保证 SET 槽空间 */
#define PAYLOAD_MAGIC 0x504C5731u
#define HEADER_SIZE 16u

typedef struct shared_s {
    volatile int armed;
    volatile int stage;
    volatile uint64_t position;
    volatile int armed_once;
    volatile int paused;
    volatile int released;
} shared_t;

typedef struct rx_state_s {
    uint64_t delivered;
    uint32_t last_tag;
    uint32_t last_len;
    int integrity_errors;
    int has_message;
} rx_state_t;

static shared_t *s_shared = NULL;

static uint32_t crc32_of(const uint8_t *buf, size_t len)
{
    uint32_t crc = 2166136261u;
    size_t i = 0;

    for (i = 0; i < len; i++) {
        crc ^= buf[i];
        crc *= 16777619u;
    }
    return crc;
}

static void build_payload(uint8_t *buf, size_t size, uint32_t tag)
{
    uint32_t magic = PAYLOAD_MAGIC;
    uint32_t len = (uint32_t)size;
    uint32_t crc = 0;
    size_t i = 0;

    memset(buf, 0, size);
    if (size < HEADER_SIZE) {
        /* 短载荷放不下头部，只按长度校验。 */
        return;
    }
    memcpy(buf + 0, &magic, 4);
    memcpy(buf + 4, &tag, 4);
    memcpy(buf + 8, &len, 4);
    for (i = HEADER_SIZE; i < size; i++) {
        buf[i] = (uint8_t)((tag + i * 13u) & 0xFFu);
    }
    crc = crc32_of(buf + HEADER_SIZE, size - HEADER_SIZE);
    memcpy(buf + 12, &crc, 4);
}

static int verify_payload(const uint8_t *buf, size_t size, uint32_t *tag)
{
    uint32_t magic = 0, stored_tag = 0, len = 0, crc = 0;
    size_t i = 0;

    *tag = 0u;
    if (size < HEADER_SIZE) {
        return 1; /* 短载荷只校验长度，由调用方比对 len。 */
    }
    memcpy(&magic, buf + 0, 4);
    memcpy(&stored_tag, buf + 4, 4);
    memcpy(&len, buf + 8, 4);
    memcpy(&crc, buf + 12, 4);
    if (magic != PAYLOAD_MAGIC || len != (uint32_t)size) {
        return 0;
    }
    for (i = HEADER_SIZE; i < size; i++) {
        if (buf[i] != (uint8_t)((stored_tag + i * 13u) & 0xFFu)) {
            return 0;
        }
    }
    if (crc != crc32_of(buf + HEADER_SIZE, size - HEADER_SIZE)) {
        return 0;
    }
    *tag = stored_tag;
    return 1;
}

static void on_msg(plx_msg_t *msg, void *user_data)
{
    rx_state_t *st = (rx_state_t *)user_data;
    uint32_t tag = 0;

    st->delivered++;
    st->has_message = 1;
    st->last_len = (uint32_t)msg->len;
    if (!verify_payload((const uint8_t *)msg->data, msg->len, &tag)) {
        st->integrity_errors++;
        return;
    }
    st->last_tag = tag;
}

static void test_hook(int stage, uint64_t position)
{
    struct timespec ts;

    if (s_shared == NULL || !s_shared->armed || stage != s_shared->stage) {
        return;
    }
    if (s_shared->position != UINT64_MAX && position != s_shared->position) {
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

static int fail(const char *what)
{
    fprintf(stderr, "FAIL: %s\n", what);
    return 1;
}

static void sleep_ms(long ms)
{
    struct timespec ts;

    ts.tv_sec = ms / 1000;
    ts.tv_nsec = (ms % 1000) * 1000000L;
    nanosleep(&ts, NULL);
}

static shared_t *make_shared(void)
{
    shared_t *sh = mmap(NULL, sizeof(*sh), PROT_READ | PROT_WRITE,
                        MAP_SHARED | MAP_ANONYMOUS, -1, 0);

    if (sh != MAP_FAILED) {
        memset(sh, 0, sizeof(*sh));
        sh->position = UINT64_MAX;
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

static int publish(plx_ctx_t *plx, const char *topic, uint32_t tag, size_t size)
{
    uint8_t buf[PLX_MAX_PAYLOAD];

    build_payload(buf, size, tag);
    return plx_pub(plx, topic, buf, size);
}

/* 子进程：安装钩子后发布一条消息，父进程决定何时放行或杀死。 */
static void child_publish(const char *topic, uint32_t tag, size_t size)
{
    plx_ctx_t *plx = plx_open(NULL);

    if (plx == NULL || plx_topic_init(plx, topic, TOPIC_SIZE) != PLX_OK) {
        _exit(3);
    }
    _exit(publish(plx, topic, tag, size) == PLX_OK ? 0 : 4);
}

/* 固定 4 槽最小区域上的子进程写者。 */
static void child_publish_small(const char *topic, uint32_t tag, size_t size)
{
    plx_ctx_t *plx = plx_open(NULL);

    if (plx == NULL || plx_topic_init(plx, topic, SMALL_TOPIC_SIZE) != PLX_OK) {
        _exit(3);
    }
    _exit(publish(plx, topic, tag, size) == PLX_OK ? 0 : 4);
}

/* Stop a tiny writer before and after the release store of the version.
 * The third writer finishes out of order after a newer commit. */
static int case_tiny_recovery(const char *topic)
{
    plx_ctx_t *ctx = plx_open(NULL);
    uint32_t value = 11u;
    plx_snapshot_t snap;
    s_shared = make_shared();
    if (!s_shared || !ctx || plx_pub(ctx, topic, &value, sizeof(value))) {
        return fail("tiny setup");
    }
    for (unsigned round = 0u; round < 3u; ++round) {
        s_shared->stage = round ? PLX_TEST_STAGE_SLOT_COMMITTED : PLX_TEST_STAGE_CLAIMED;
        s_shared->armed = 1;
        s_shared->armed_once = s_shared->released = s_shared->paused = 0;
        pid_t child = fork();
        if (child < 0) {
            return fail("tiny fork");
        }
        if (!child) {
            plx_ctx_t *writer = plx_open(NULL);
            plx_test_hook = test_hook;
            value = 22u + 11u * round;
            _exit(writer && !plx_pub(writer, topic, &value, sizeof(value)) ? 0 : 1);
        }
        bool paused = wait_flag(&s_shared->paused, 5000);
        bool complete = false;
        int status = 0;
        if (paused && round == 2u) {
            value = 55u;
            complete = !plx_pub(ctx, topic, &value, sizeof(value));
            __atomic_store_n(&s_shared->released, 1, __ATOMIC_SEQ_CST);
        } else {
            (void)kill(child, SIGKILL);
        }
        if (waitpid(child, &status, 0) != child || !paused ||
            (round == 2u ? (!complete || !WIFEXITED(status) || WEXITSTATUS(status)) :
                           (!WIFSIGNALED(status) || WTERMSIG(status) != SIGKILL))) {
            return fail("tiny writer stop");
        }
        const uint64_t versions[] = {1u, 2u, 4u};
        const uint32_t values[] = {11u, 33u, 55u};
        for (unsigned retry = 0; ; ++retry) {
            if (!plx_snapshot(ctx, topic, &value, sizeof(value), &snap) &&
                snap.version == versions[round] && snap.len == sizeof(value) && value == values[round]) {
                break;
            }
            if (retry >= 300u) {
                return fail("tiny slot recovery or stale commit");
            }
            sleep_ms(5);
        }
    }
    for (uint32_t i = 1u; i <= 256u; i++) {
        if (plx_pub(ctx, topic, &i, sizeof(i)) ||
            plx_snapshot(ctx, topic, &value, sizeof(value), &snap) ||
            value != i || snap.version != i + 4u) {
            return fail("tiny slot reuse");
        }
    }
    plx_close(ctx);
    (void)munmap(s_shared, sizeof(*s_shared));
    puts("tiny recovery ok: abandoned claim, committed crash, late writer and slot reuse");
    return 0;
}

static int case_reserved_pause(const char *topic)
{
    plx_ctx_t *plx = NULL;
    rx_state_t rx;
    pid_t child = 0;
    int status = 0;
    uint32_t tag = 0;
    int rc = 1;
    long i = 0;

    memset(&rx, 0, sizeof(rx));
    s_shared = make_shared();
    if (s_shared == NULL) {
        return fail("shared mmap");
    }
    s_shared->armed = 1;
    s_shared->stage = PLX_TEST_STAGE_RESERVED;
    plx_test_hook = test_hook;

    plx = plx_open(NULL);
    if (plx == NULL || plx_topic_init(plx, topic, TOPIC_SIZE) != PLX_OK ||
        plx_subscribe(plx, topic, on_msg, &rx) <= 0) {
        return fail("open/init/subscribe");
    }
    child = fork();
    if (child == 0) {
        child_publish(topic, 1u, 128u);
    }
    if (!wait_flag(&s_shared->paused, 5000)) {
        return fail("child did not reach reserved pause");
    }
    /* 订阅者先建立游标，再让另一个写者绕环覆盖全部槽位。 */
    (void)plx_poll(plx, 0); /* 预读排空当前样本，返回值不影响后续发布校验。 */
    for (i = 0; i < 3 * 16; i++) {
        tag = 100u + (uint32_t)i;
        if (publish(plx, topic, tag, 128u) != PLX_OK) {
            return fail("wrap publish must succeed");
        }
    }
    while (plx_poll(plx, 100) == 1) {
        /* 取最新值。 */
    }
    if (rx.integrity_errors != 0 || !rx.has_message || rx.last_tag != tag) {
        fprintf(stderr, "tag=%u expect=%u errors=%d\n", rx.last_tag, tag,
                rx.integrity_errors);
        return fail("reader must see latest committed value before release");
    }
    /* 放行暂停写者：它预留的位置已被更新一圈占用，必须换位置重试而不是覆盖新数据。 */
    __atomic_store_n(&s_shared->released, 1, __ATOMIC_SEQ_CST);
    if (waitpid(child, &status, 0) != child || !WIFEXITED(status) ||
        WEXITSTATUS(status) != 0) {
        fprintf(stderr, "child status=%d\n", status);
        return fail("paused writer must succeed after retry");
    }
    while (plx_poll(plx, 200) == 1) {
        /* 取最新值。 */
    }
    if (rx.integrity_errors != 0 || rx.last_tag != 1u) {
        fprintf(stderr, "tag=%u expect=1 errors=%d\n", rx.last_tag,
                rx.integrity_errors);
        return fail("paused writer payload must be latest and intact");
    }
    printf("reserved_pause ok: wrap_tag=%u final_tag=%u delivered=%" PRIu64 "\n",
           tag, rx.last_tag, rx.delivered);
    rc = 0;
    plx_close(plx);
    return rc;
}

static int case_out_of_order(const char *topic)
{
    plx_ctx_t *plx = NULL;
    rx_state_t rx;
    pid_t child = 0;
    int status = 0;
    int rc = 1;

    memset(&rx, 0, sizeof(rx));
    s_shared = make_shared();
    if (s_shared == NULL) {
        return fail("shared mmap");
    }
    s_shared->armed = 1;
    s_shared->stage = PLX_TEST_STAGE_SLOT_COMMITTED;
    plx_test_hook = test_hook;

    plx = plx_open(NULL);
    if (plx == NULL || plx_topic_init(plx, topic, TOPIC_SIZE) != PLX_OK ||
        plx_subscribe(plx, topic, on_msg, &rx) <= 0) {
        return fail("open/init/subscribe");
    }
    child = fork();
    if (child == 0) {
        child_publish(topic, 1u, 128u);
    }
    if (!wait_flag(&s_shared->paused, 5000)) {
        return fail("child did not reach slot-committed pause");
    }
    (void)plx_poll(plx, 0); /* 预读排空当前样本，返回值不影响后续发布校验。 */
    if (publish(plx, topic, 2u, 128u) != PLX_OK) {
        return fail("second writer publish");
    }
    while (plx_poll(plx, 100) == 1) {
        /* 取最新值。 */
    }
    if (rx.last_tag != 2u || rx.integrity_errors != 0) {
        return fail("reader must see the later committed position");
    }
    /* 放行：晚完成的写者位置更小，committed_pos 不得倒退。 */
    __atomic_store_n(&s_shared->released, 1, __ATOMIC_SEQ_CST);
    if (waitpid(child, &status, 0) != child || !WIFEXITED(status) ||
        WEXITSTATUS(status) != 0) {
        return fail("late writer must finish successfully");
    }
    while (plx_poll(plx, 100) == 1) {
        /* 取最新值。 */
    }
    if (rx.last_tag != 2u || rx.integrity_errors != 0) {
        fprintf(stderr, "tag=%u errors=%d\n", rx.last_tag, rx.integrity_errors);
        return fail("committed position must not move backwards");
    }
    printf("out_of_order ok: latest_tag=%u delivered=%" PRIu64 "\n", rx.last_tag,
           rx.delivered);
    rc = 0;
    plx_close(plx);
    return rc;
}

static int case_kill_writer(const char *topic)
{
    plx_ctx_t *plx = NULL;
    rx_state_t rx;
    pid_t child = 0;
    uint32_t tag = 0;
    long i = 0;
    int rc = 1;

    memset(&rx, 0, sizeof(rx));
    s_shared = make_shared();
    if (s_shared == NULL) {
        return fail("shared mmap");
    }
    s_shared->armed = 1;
    s_shared->stage = PLX_TEST_STAGE_CLAIMED;
    plx_test_hook = test_hook;

    plx = plx_open(NULL);
    if (plx == NULL || plx_topic_init(plx, topic, TOPIC_SIZE) != PLX_OK ||
        plx_subscribe(plx, topic, on_msg, &rx) <= 0) {
        return fail("open/init/subscribe");
    }
    child = fork();
    if (child == 0) {
        child_publish(topic, 1u, 128u);
    }
    if (!wait_flag(&s_shared->paused, 5000)) {
        return fail("child did not reach claimed pause");
    }
    /* 写者在独占槽位期间被强杀；daemon 断连后必须回收该 claim。 */
    (void)kill(child, SIGKILL); /* 模拟写者崩溃或清理子进程，不覆盖主断言。 */
    (void)waitpid(child, NULL, 0); /* 回收子进程，不覆盖主断言。 */
    sleep_ms(500);
    for (i = 0; i < 3 * 16; i++) {
        tag = 200u + (uint32_t)i;
        if (publish(plx, topic, tag, 128u) != PLX_OK) {
            return fail("publish must succeed after crash reclaim");
        }
    }
    while (plx_poll(plx, 100) == 1) {
        /* 取最新值。 */
    }
    if (rx.integrity_errors != 0 || rx.last_tag != tag) {
        fprintf(stderr, "tag=%u expect=%u errors=%d\n", rx.last_tag, tag,
                rx.integrity_errors);
        return fail("reader must see intact latest value after reclaim");
    }
    printf("kill_writer ok: last_tag=%u delivered=%" PRIu64 "\n", rx.last_tag,
           rx.delivered);
    rc = 0;
    plx_close(plx);
    return rc;
}

static int case_lengths(const char *topic)
{
    static const size_t sizes[] = {0u, 1u, 7u, 8u, 9u, 63u, 64u, 4095u, 4096u};
    plx_ctx_t *plx = NULL;
    rx_state_t rx;
    size_t index = 0u;
    uint32_t tag = 0;
    int rc = 1;

    memset(&rx, 0, sizeof(rx));
    plx = plx_open(NULL);
    if (plx == NULL || plx_topic_init(plx, topic, TOPIC_SIZE) != PLX_OK ||
        plx_subscribe(plx, topic, on_msg, &rx) <= 0) {
        return fail("open/init/subscribe");
    }
    for (index = 0u; index < sizeof(sizes) / sizeof(sizes[0]); index++) {
        tag = 300u + (uint32_t)index;
        rx.has_message = 0;
        if (publish(plx, topic, tag, sizes[index]) != PLX_OK) {
            fprintf(stderr, "size=%zu\n", sizes[index]);
            return fail("publish length case");
        }
        if (plx_poll(plx, 1000) != 1) {
            fprintf(stderr, "size=%zu\n", sizes[index]);
            return fail("poll length case");
        }
        if (!rx.has_message || rx.last_len != (uint32_t)sizes[index] ||
            rx.integrity_errors != 0) {
            fprintf(stderr, "size=%zu tag=%u len=%u errors=%d\n", sizes[index],
                    rx.last_tag, rx.last_len, rx.integrity_errors);
            return fail("length case mismatch");
        }
        if (sizes[index] >= HEADER_SIZE && rx.last_tag != tag) {
            fprintf(stderr, "size=%zu tag=%u expect=%u\n", sizes[index],
                    rx.last_tag, tag);
            return fail("length case tag mismatch");
        }
    }
    printf("lengths ok: cases=%zu delivered=%" PRIu64 "\n",
           sizeof(sizes) / sizeof(sizes[0]), rx.delivered);
    rc = 0;
    plx_close(plx);
    return rc;
}

/* ---- 阶段二复审补充用例：最后已提交样本保护、泄漏推进、断连兜底唤醒 ---- */

static int read_last(plx_ctx_t *plx, rx_state_t *rx, uint32_t *tag)
{
    int drained = 0;

    while (plx_poll(plx, 200) == 1) {
        drained++;
    }
    if (!rx->has_message) {
        return 0;
    }
    *tag = rx->last_tag;
    return 1;
}

/*
 * 暂停写者占住一个槽后，后续写者不得覆盖“最后一个已提交样本”所在槽；
 * 极小环无可用备份时必须有界返回 BUSY，且最后值仍可读；恢复后可继续发布。
 */
static int case_last_sample(const char *topic)
{
    plx_ctx_t *plx = NULL;
    rx_state_t rx;
    pid_t child = 0;
    pid_t child2 = 0;
    pid_t child3 = 0;
    int status = 0;
    int rv = 0;
    uint32_t tag = 0;
    uint32_t base = 400u;
    int published = 0;
    int busy = 0;
    int i = 0;
    int pub_rv = 0;

    memset(&rx, 0, sizeof(rx));
    s_shared = make_shared();
    if (s_shared == NULL) {
        return fail("shared mmap");
    }
    s_shared->armed = 0;
    s_shared->stage = PLX_TEST_STAGE_CLAIMED;
    plx_test_hook = test_hook;

    plx = plx_open(NULL);
    if (plx == NULL || plx_topic_init(plx, topic, SMALL_TOPIC_SIZE) != PLX_OK ||
        plx_subscribe(plx, topic, on_msg, &rx) <= 0) {
        return fail("open/init/subscribe");
    }
    if (publish(plx, topic, base, 128u) != PLX_OK) {
        return fail("seed publish");
    }
    if (!read_last(plx, &rx, &tag) || tag != base) {
        return fail("seed value must be readable");
    }
    /* 种子发布完成后才武装钩子，避免父进程自己在占槽阶段被暂停。 */
    s_shared->armed = 1;
    child = fork();
    if (child == 0) {
        child_publish_small(topic, 1u, 128u);
    }
    if (!wait_flag(&s_shared->paused, 5000)) {
        return fail("child did not reach claimed pause");
    }
    for (i = 0; i < 40; i++) {
        pub_rv = publish(plx, topic, base + 1u + (uint32_t)i, 128u);
        if (pub_rv == PLX_OK) {
            published++;
            continue;
        }
        if (pub_rv == PLX_ERR_BUSY) {
            busy++;
            break;
        }
        return fail("unexpected publish error");
    }
    if (published == 0) {
        return fail("at least one publish must succeed while a slot is held");
    }
    if (!read_last(plx, &rx, &tag)) {
        return fail("last committed sample must stay readable");
    }
    if (rx.integrity_errors != 0) {
        return fail("last committed sample must stay intact");
    }
    if (tag != base + (uint32_t)published) {
        fprintf(stderr, "tag=%u expect=%u\n", tag, base + (uint32_t)published);
        return fail("last committed sample must be the newest published value");
    }
    /* 杀死暂停写者后槽位被回收，发布必须恢复。 */
    (void)kill(child, SIGKILL); /* 模拟写者崩溃或清理子进程，不覆盖主断言。 */
    (void)waitpid(child, &status, 0); /* 回收子进程，不覆盖主断言。 */
    sleep_ms(500);
    if (publish(plx, topic, base + 500u, 128u) != PLX_OK) {
        return fail("publish must resume after reclaim");
    }
    if (!read_last(plx, &rx, &tag) || tag != base + 500u) {
        return fail("latest value must be readable after recovery");
    }

    /* 三个暂停写者占住全部 3 个非 active 槽、active 槽又是最后已提交样本时，
     * 必须有界返回 BUSY，而不是覆盖最后值或阻塞；全部回收后恢复。 */
    s_shared->armed_once = 0;
    s_shared->paused = 0;
    s_shared->released = 0;
    child = fork();
    if (child == 0) {
        child_publish_small(topic, 2u, 128u);
    }
    if (!wait_flag(&s_shared->paused, 5000)) {
        return fail("second child did not reach claimed pause");
    }
    s_shared->armed_once = 0;
    s_shared->paused = 0;
    child2 = fork();
    if (child2 == 0) {
        child_publish_small(topic, 3u, 128u);
    }
    if (!wait_flag(&s_shared->paused, 5000)) {
        return fail("third child did not reach claimed pause");
    }
    s_shared->armed_once = 0;
    s_shared->paused = 0;
    child3 = fork();
    if (child3 == 0) {
        child_publish_small(topic, 4u, 128u);
    }
    if (!wait_flag(&s_shared->paused, 5000)) {
        return fail("fourth child did not reach claimed pause");
    }
    rv = publish(plx, topic, base + 600u, 128u);
    if (rv != PLX_ERR_BUSY) {
        fprintf(stderr, "rv=%d\n", rv);
        return fail("no usable backup slot must yield bounded BUSY");
    }
    if (!read_last(plx, &rx, &tag) || tag != base + 500u ||
        rx.integrity_errors != 0) {
        fprintf(stderr, "tag=%u\n", tag);
        return fail("last committed sample must survive bounded BUSY");
    }
    (void)kill(child, SIGKILL); /* 模拟写者崩溃或清理子进程，不覆盖主断言。 */
    (void)kill(child2, SIGKILL); /* 模拟写者崩溃或清理子进程，不覆盖主断言。 */
    (void)kill(child3, SIGKILL); /* 模拟写者崩溃或清理子进程，不覆盖主断言。 */
    (void)waitpid(child, &status, 0); /* 回收子进程，不覆盖主断言。 */
    (void)waitpid(child2, &status, 0); /* 回收子进程，不覆盖主断言。 */
    (void)waitpid(child3, &status, 0); /* 回收子进程，不覆盖主断言。 */
    sleep_ms(500);
    if (publish(plx, topic, base + 700u, 128u) != PLX_OK) {
        return fail("publish must resume after all slots are reclaimed");
    }
    if (!read_last(plx, &rx, &tag) || tag != base + 700u) {
        return fail("latest value must be readable after full recovery");
    }
    printf("last_sample ok: published=%d busy=%d last_tag=%u\n", published, busy,
           tag);
    plx_close(plx);
    return 0;
}

/* 写者完成槽位提交但未推进 committed_pos 就被杀：daemon 必须补推进，避免消息泄漏。 */
static int case_leak_advance(const char *topic)
{
    plx_ctx_t *plx = NULL;
    rx_state_t rx;
    pid_t child = 0;
    int status = 0;
    uint32_t tag = 0;

    memset(&rx, 0, sizeof(rx));
    s_shared = make_shared();
    if (s_shared == NULL) {
        return fail("shared mmap");
    }
    s_shared->armed = 1;
    s_shared->stage = PLX_TEST_STAGE_SLOT_COMMITTED;
    plx_test_hook = test_hook;

    plx = plx_open(NULL);
    if (plx == NULL || plx_topic_init(plx, topic, TOPIC_SIZE) != PLX_OK ||
        plx_subscribe(plx, topic, on_msg, &rx) <= 0) {
        return fail("open/init/subscribe");
    }
    child = fork();
    if (child == 0) {
        child_publish(topic, 900u, 128u);
    }
    if (!wait_flag(&s_shared->paused, 5000)) {
        return fail("child did not reach slot-committed pause");
    }
    (void)kill(child, SIGKILL); /* 模拟写者崩溃或清理子进程，不覆盖主断言。 */
    (void)waitpid(child, &status, 0); /* 回收子进程，不覆盖主断言。 */
    sleep_ms(500);
    if (!read_last(plx, &rx, &tag)) {
        return fail("completed-but-unadvanced message must become readable");
    }
    if (tag != 900u || rx.integrity_errors != 0) {
        fprintf(stderr, "tag=%u errors=%d\n", tag, rx.integrity_errors);
        return fail("daemon must advance committed_pos for completed slot");
    }
    printf("leak_advance ok: tag=%u\n", tag);
    plx_close(plx);
    return 0;
}

/* 半写槽绝不能被提升：写者在占槽后被杀，读者不得看到它的数据。 */
static int case_half_written(const char *topic)
{
    plx_ctx_t *plx = NULL;
    rx_state_t rx;
    pid_t child = 0;
    int status = 0;
    uint32_t tag = 0;

    memset(&rx, 0, sizeof(rx));
    s_shared = make_shared();
    if (s_shared == NULL) {
        return fail("shared mmap");
    }
    s_shared->armed = 0;
    s_shared->stage = PLX_TEST_STAGE_CLAIMED;
    plx_test_hook = test_hook;

    plx = plx_open(NULL);
    if (plx == NULL || plx_topic_init(plx, topic, TOPIC_SIZE) != PLX_OK ||
        plx_subscribe(plx, topic, on_msg, &rx) <= 0) {
        return fail("open/init/subscribe");
    }
    if (publish(plx, topic, 700u, 128u) != PLX_OK) {
        return fail("seed publish");
    }
    s_shared->armed = 1;
    child = fork();
    if (child == 0) {
        child_publish(topic, 999u, 128u);
    }
    if (!wait_flag(&s_shared->paused, 5000)) {
        return fail("child did not reach claimed pause");
    }
    (void)kill(child, SIGKILL); /* 模拟写者崩溃或清理子进程，不覆盖主断言。 */
    (void)waitpid(child, &status, 0); /* 回收子进程，不覆盖主断言。 */
    sleep_ms(500);
    if (!read_last(plx, &rx, &tag)) {
        return fail("seed value must remain readable");
    }
    if (tag != 700u || rx.integrity_errors != 0) {
        fprintf(stderr, "tag=%u errors=%d\n", tag, rx.integrity_errors);
        return fail("half-written slot must never be promoted");
    }
    printf("half_written ok: tag=%u\n", tag);
    plx_close(plx);
    return 0;
}

/* 发布者在推进 committed_pos 之后、置 dirty 之前被杀：等待者仍必须被唤醒。 */
static int case_wake_fallback(const char *topic)
{
    plx_ctx_t *plx = NULL;
    rx_state_t rx;
    pid_t child = 0;
    int status = 0;

    memset(&rx, 0, sizeof(rx));
    s_shared = make_shared();
    if (s_shared == NULL) {
        return fail("shared mmap");
    }
    s_shared->armed = 1;
    s_shared->stage = PLX_TEST_STAGE_COMMITTED;
    plx_test_hook = test_hook;

    plx = plx_open(NULL);
    if (plx == NULL || plx_topic_init(plx, topic, TOPIC_SIZE) != PLX_OK ||
        plx_subscribe(plx, topic, on_msg, &rx) <= 0) {
        return fail("open/init/subscribe");
    }
    child = fork();
    if (child == 0) {
        child_publish(topic, 800u, 128u);
    }
    if (!wait_flag(&s_shared->paused, 5000)) {
        return fail("child did not reach committed pause");
    }
    /* 父进程先进入阻塞等待，再杀死发布者，验证断连兜底唤醒。 */
    if (kill(child, SIGKILL) != 0) {
        return fail("kill child");
    }
    if (plx_poll(plx, 5000) != 1 || !rx.has_message || rx.last_tag != 800u) {
        fprintf(stderr, "final=%d tag=%u\n", rx.has_message, rx.last_tag);
        return fail("disconnect must wake waiters for advanced message");
    }
    (void)waitpid(child, &status, 0); /* 回收子进程，不覆盖主断言。 */
    printf("wake_fallback ok: tag=%u\n", rx.last_tag);
    plx_close(plx);
    return 0;
}

static int case_subscribe_pending(const char *topic)
{
    plx_ctx_t *plx = NULL;
    rx_state_t rx = {0};
    pid_t child = -1;
    int status = 0;
    int result = 1;

    s_shared = make_shared();
    if (s_shared == NULL) {
        goto out;
    }
    plx = plx_open(NULL);
    if (plx == NULL || plx_topic_init(plx, topic, TOPIC_SIZE) != PLX_OK ||
        publish(plx, topic, 100u, 128u) != PLX_OK) {
        goto out;
    }
    s_shared->armed = 1;
    s_shared->stage = PLX_TEST_STAGE_SLOT_COMMITTED;
    plx_test_hook = test_hook;
    child = fork();
    if (child == 0) {
        plx_close(plx);
        child_publish(topic, 101u, 128u);
    }
    if (child < 0 || !wait_flag(&s_shared->paused, 5000) ||
        plx_subscribe(plx, topic, on_msg, &rx) <= 0 ||
        plx_poll(plx, 0) != 0 || rx.delivered != 0u) {
        goto out;
    }
    __atomic_store_n(&s_shared->released, 1, __ATOMIC_SEQ_CST);
    if (waitpid(child, &status, 0) != child) {
        goto out;
    }
    child = -1;
    if (!WIFEXITED(status) || WEXITSTATUS(status) != 0 ||
        plx_poll(plx, 1000) != 1 || rx.delivered != 1u ||
        rx.last_tag != 101u || rx.integrity_errors != 0) {
        goto out;
    }
    printf("subscribe_pending ok: tag=%u\n", rx.last_tag);
    result = 0;

out:
    if (child > 0) {
        (void)kill(child, SIGKILL);
        (void)waitpid(child, NULL, 0);
    }
    plx_test_hook = NULL;
    plx_close(plx);
    if (s_shared != NULL) {
        (void)munmap(s_shared, sizeof(*s_shared));
        s_shared = NULL;
    }
    return result == 0 ? 0 : fail("subscribe must skip only the already-active sample");
}

typedef struct reuse_shared_s {
    _Atomic int reader_ready;
    _Atomic int reader_start;
    _Atomic int reader_selected;
    _Atomic int reader_resume;
    _Atomic int reader_done;
    uint64_t reader_slot;
    rx_state_t rx;
    int poll_result;
} reuse_shared_t;

static reuse_shared_t *s_reuse = NULL;
static uint64_t s_reuse_writer_slot = UINT64_MAX;
static bool s_reuse_released = false;
static bool s_reuse_finished = false;

static bool wait_reuse_flag(const _Atomic int *flag)
{
    int i = 0;

    for (i = 0; i < 500; i++) {
        if (atomic_load_explicit(flag, memory_order_acquire) != 0) {
            return true;
        }
        sleep_ms(10);
    }
    return false;
}

static void reuse_reader_hook(int stage, uint64_t position)
{
    if (stage == PLX_TEST_STAGE_ACTIVE_READ &&
        atomic_load_explicit(&s_reuse->reader_selected, memory_order_relaxed) == 0) {
        s_reuse->reader_slot = position;
        atomic_store_explicit(&s_reuse->reader_selected, 1, memory_order_release);
        if (!wait_reuse_flag(&s_reuse->reader_resume)) {
            _exit(4);
        }
    }
}

static void reuse_writer_hook(int stage, uint64_t position)
{
    if (stage == PLX_TEST_STAGE_RESERVED) {
        s_reuse_writer_slot = position;
    } else if (stage == PLX_TEST_STAGE_SLOT_COMMITTED &&
               s_reuse_writer_slot == s_reuse->reader_slot) {
        /* Resume RX with the old active slot rewritten, but not yet published. */
        s_reuse_released = true;
        atomic_store_explicit(&s_reuse->reader_resume, 1, memory_order_release);
        s_reuse_finished = wait_reuse_flag(&s_reuse->reader_done);
    }
}

static void reuse_reader(const char *topic)
{
    plx_ctx_t *plx = plx_open(NULL);

    if (plx == NULL || plx_topic_init(plx, topic, TOPIC_SIZE) != PLX_OK ||
        plx_subscribe(plx, topic, on_msg, &s_reuse->rx) <= 0) {
        _exit(3);
    }
    atomic_store_explicit(&s_reuse->reader_ready, 1, memory_order_release);
    if (!wait_reuse_flag(&s_reuse->reader_start)) {
        _exit(4);
    }
    plx_test_hook = reuse_reader_hook;
    s_reuse->poll_result = plx_poll(plx, 0);
    atomic_store_explicit(&s_reuse->reader_done, 1, memory_order_release);
    plx_close(plx);
    _exit(0);
}

static int case_unpublished_reuse(const char *topic)
{
    plx_ctx_t *plx = NULL;
    pid_t child = -1;
    uint32_t tag = 0u;
    int status = 0;
    int result = 1;

    s_reuse = mmap(NULL, sizeof(*s_reuse), PROT_READ | PROT_WRITE,
                   MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    if (s_reuse == MAP_FAILED) {
        s_reuse = NULL;
        goto out;
    }
    atomic_init(&s_reuse->reader_ready, 0);
    atomic_init(&s_reuse->reader_start, 0);
    atomic_init(&s_reuse->reader_selected, 0);
    atomic_init(&s_reuse->reader_resume, 0);
    atomic_init(&s_reuse->reader_done, 0);
    child = fork();
    if (child == 0) {
        reuse_reader(topic);
    }
    if (child < 0 || !wait_reuse_flag(&s_reuse->reader_ready)) {
        goto out;
    }
    plx = plx_open(NULL);
    if (plx == NULL || plx_topic_init(plx, topic, TOPIC_SIZE) != PLX_OK ||
        publish(plx, topic, 200u, 128u) != PLX_OK) {
        goto out;
    }
    atomic_store_explicit(&s_reuse->reader_start, 1, memory_order_release);
    if (!wait_reuse_flag(&s_reuse->reader_selected)) {
        goto out;
    }
    plx_test_hook = reuse_writer_hook;
    for (tag = 201u; tag <= 204u; tag++) {
        if (publish(plx, topic, tag, 128u) != PLX_OK) {
            goto out;
        }
        if (s_reuse_released) {
            break;
        }
    }
    if (!s_reuse_finished || waitpid(child, &status, 0) != child) {
        goto out;
    }
    child = -1;
    if (!WIFEXITED(status) || WEXITSTATUS(status) != 0 ||
        s_reuse->poll_result != 1 || s_reuse->rx.delivered != 1u ||
        s_reuse->rx.last_tag != tag - 1u || s_reuse->rx.integrity_errors != 0) {
        fprintf(stderr, "poll=%d delivered=%" PRIu64 " tag=%u expect=%u\n",
                s_reuse->poll_result, s_reuse->rx.delivered, s_reuse->rx.last_tag,
                tag - 1u);
        goto out;
    }
    printf("unpublished_reuse ok: active=%u unpublished=%u\n", tag - 1u, tag);
    result = 0;

out:
    if (child > 0) {
        (void)kill(child, SIGKILL);
        (void)waitpid(child, NULL, 0);
    }
    plx_test_hook = NULL;
    plx_close(plx);
    if (s_reuse != NULL) {
        (void)munmap(s_reuse, sizeof(*s_reuse));
        s_reuse = NULL;
    }
    return result == 0 ? 0 : fail("reader must not deliver an unpublished reused slot");
}

/*
 * 功能：多写者安全回归测试入口。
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
    if (strcmp(argv[2], "tiny_recovery") == 0) {
        return case_tiny_recovery(argv[1]);
    }
    if (strcmp(argv[2], "reserved_pause") == 0) {
        return case_reserved_pause(argv[1]);
    }
    if (strcmp(argv[2], "out_of_order") == 0) {
        return case_out_of_order(argv[1]);
    }
    if (strcmp(argv[2], "kill_writer") == 0) {
        return case_kill_writer(argv[1]);
    }
    if (strcmp(argv[2], "lengths") == 0) {
        return case_lengths(argv[1]);
    }
    if (strcmp(argv[2], "last_sample") == 0) {
        return case_last_sample(argv[1]);
    }
    if (strcmp(argv[2], "leak_advance") == 0) {
        return case_leak_advance(argv[1]);
    }
    if (strcmp(argv[2], "half_written") == 0) {
        return case_half_written(argv[1]);
    }
    if (strcmp(argv[2], "wake_fallback") == 0) {
        return case_wake_fallback(argv[1]);
    }
    if (strcmp(argv[2], "subscribe_pending") == 0) {
        return case_subscribe_pending(argv[1]);
    }
    if (strcmp(argv[2], "unpublished_reuse") == 0) {
        return case_unpublished_reuse(argv[1]);
    }
    fprintf(stderr, "unknown case %s\n", argv[2]);
    return 2;
}
