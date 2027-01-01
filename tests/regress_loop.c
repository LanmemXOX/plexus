/* 单线程调度、首次写入规格和自订阅回归。 */
#include "plexus/plexus.h"

#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

typedef struct loop_test_s {
    plx_ctx_t *ctx;
    plx_timer_id_t timer;
    unsigned ticks, messages;
} loop_test_t;

static void never(plx_ctx_t *ctx, void *ud)
{
    (void)ctx;
    (void)ud;
    assert(0);
}

static void stop(plx_ctx_t *ctx, void *ud)
{
    loop_test_t *test = ud;
    test->ticks++;
    assert(plx_stop(ctx) == PLX_OK);
}

static void periodic(plx_ctx_t *ctx, void *ud)
{
    loop_test_t *test = ud;
    assert(ctx == test->ctx && plx_run(ctx) == PLX_ERR_BUSY);
    assert(plx_poll(ctx, 0) == PLX_ERR_BUSY);
    if (++test->ticks == 3u) {
        assert(plx_timer_cancel(ctx, test->timer) == PLX_OK);
        assert(plx_delay(ctx, 0, stop, test) > 0);
    }
}

static void timer_only(void)
{
    loop_test_t test = {plx_open(NULL), 0, 0, 0};
    plx_ctx_t *ctx = test.ctx;
    struct timespec start, end;
    assert(ctx && plx_run(ctx) == PLX_OK && plx_stop(ctx) == PLX_ERR_INVAL);
    assert(plx_timer(ctx, 0, never, NULL) == PLX_ERR_INVAL);
    assert(plx_delay(ctx, -1, never, NULL) == PLX_ERR_INVAL);
    assert(plx_delay(ctx, 0, NULL, NULL) == PLX_ERR_INVAL);
    int id = plx_delay(ctx, 0, never, NULL);
    assert(id > 0 && plx_timer_cancel(ctx, id) == PLX_OK);
    assert(plx_timer_cancel(ctx, id) == PLX_ERR_NOTFOUND);
    assert(plx_delay(ctx, 0, stop, &test) > 0);
    assert(plx_delay(ctx, 0, stop, &test) > 0);
    assert(plx_run(ctx) == PLX_OK && test.ticks == 1u);
    assert(plx_run(ctx) == PLX_OK && test.ticks == 2u);
    test.ticks = 0u;
    assert(clock_gettime(CLOCK_MONOTONIC, &start) == 0);
    test.timer = plx_timer(ctx, 2, periodic, &test);
    assert(test.timer > 0 && plx_run(ctx) == PLX_OK && test.ticks == 4u);
    assert(clock_gettime(CLOCK_MONOTONIC, &end) == 0);
    assert((end.tv_sec - start.tv_sec) * 1000000000LL + end.tv_nsec - start.tv_nsec >= 6000000);
    assert(plx_timer_cancel(ctx, test.timer) == PLX_ERR_NOTFOUND);
    assert(plx_run(ctx) == PLX_OK);
    plx_close(ctx);
}

static void begin(plx_ctx_t *ctx, void *ud)
{
    (void)ud;
    assert(plx_pub(ctx, "self/state", "A", 1u) == PLX_OK);
}

static void receive(plx_msg_t *msg, void *ud)
{
    loop_test_t *test = ud;
    plx_ctx_t *ctx = test->ctx;
    assert(plx_run(ctx) == PLX_ERR_BUSY && plx_poll(ctx, 0) == PLX_ERR_BUSY);
    assert(plx_sub(ctx, "other", receive, test) == PLX_ERR_BUSY);
    assert(plx_unsubscribe(ctx, 1) == PLX_ERR_BUSY);
    assert(plx_set_wait(ctx, "self/cmd", 0) == PLX_ERR_BUSY);
    assert(plx_set(ctx, "self/cmd", NULL, 0, 1) == PLX_ERR_BUSY);
    assert(msg->len == 1u);
    if (test->messages++ == 0u) {
        assert(msg->kind == PLX_MSG_PUB && !strcmp(msg->topic, "self/state"));
        assert(plx_set(ctx, "self/cmd", "B", 1u, 0) == PLX_OK);
        assert(plx_set(ctx, "self/cmd", "C", 1u, 0) == PLX_ERR_BUSY);
        assert(!memcmp(msg->data, "A", 1u));
    } else {
        assert(msg->kind == PLX_MSG_SET && !strcmp(msg->topic, "self/cmd"));
        assert(!memcmp(msg->data, "B", 1u));
        assert(plx_stop(ctx) == PLX_OK);
    }
}

static void self_delivery(void)
{
    loop_test_t test = {plx_open(NULL), 0, 0, 0};
    plx_ctx_t *ctx = test.ctx;
    assert(ctx && plx_sub(ctx, "self/*", receive, &test) > 0);
    assert(plx_delay(ctx, 10, begin, NULL) > 0);
    assert(plx_delay(ctx, 2000, never, NULL) > 0);
    assert(plx_run(ctx) == PLX_OK && test.messages == 2u);
    assert(plx_set_wait(ctx, "self/cmd", 500) == PLX_OK);
    plx_close(ctx);
}

static void stop_each(plx_msg_t *msg, void *ud)
{
    loop_test_t *test = ud;
    assert(msg->kind == PLX_MSG_PUB);
    test->messages++;
    assert(plx_stop(test->ctx) == PLX_OK);
}

static void resume_batches(unsigned count)
{
    loop_test_t test = {plx_open(NULL), 0, 0, 0};
    plx_ctx_t *ctx = test.ctx;
    assert(ctx && plx_sub(ctx, "batch/*", stop_each, &test) > 0);
    for (unsigned i = 0u; i < count; ++i) {
        char name[32];
        snprintf(name, sizeof(name), "batch/%u", i);
        assert(plx_pub(ctx, name, &i, sizeof(i)) == PLX_OK);
    }
    assert(plx_delay(ctx, 3000, never, NULL) > 0);
    for (unsigned i = 1u; i <= count; ++i) {
        assert(plx_run(ctx) == PLX_OK && test.messages == i);
    }
    assert(plx_poll(ctx, 0) == 0);
    plx_close(ctx);
}

static void repeat(plx_msg_t *msg, void *ud)
{
    loop_test_t *test = ud;
    if (!test->messages++) {
        assert(plx_delay(test->ctx, 5, stop, test) > 0);
    }
    assert(plx_pub(test->ctx, msg->topic, msg->data, msg->len) == PLX_OK);
}

static void busy_loop(void)
{
    loop_test_t test = {plx_open(NULL), 0, 0, 0};
    plx_ctx_t *ctx = test.ctx;
    assert(ctx && plx_sub(ctx, "busy", repeat, &test) > 0);
    assert(plx_pub(ctx, "busy", NULL, 0u) == PLX_OK);
    assert(plx_run(ctx) == PLX_OK && test.messages && test.ticks == 1u);
    plx_close(ctx);
}

static void capacities(void)
{
    static const unsigned lengths[] = {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 16, 32, 63, 64, 65,
                                       255, 256, 257, 512, 513, 1152, 1153, 2048, 2049, 4096};
    plx_ctx_t *a = plx_open(NULL), *b = plx_open(NULL);
    char data[4097] = {0};
    assert(a && b);
    assert(plx_pub(a, "too_big", data, sizeof(data)) == PLX_ERR_LIMIT);
    assert(plx_set_wait(a, "too_big", 0) == PLX_ERR_NOTFOUND);
    for (unsigned i = 0; i < sizeof(lengths) / sizeof(*lengths); ++i) {
        char topic[32];
        unsigned len = lengths[i], other = len ? len - 1u : 1u;
        snprintf(topic, sizeof(topic), "auto/%u", len);
        int rc = i % 2 ? plx_pub(a, topic, data, len) :
                         plx_set(a, topic, len ? data : NULL, len, 0);
        assert(rc == PLX_OK && plx_set_wait(a, topic, 0) == PLX_OK);
        assert(plx_pub(b, topic, data, other) == PLX_ERR_INVAL);
        assert(plx_set(b, topic, data, other, 0) == PLX_ERR_INVAL);
        assert(plx_topic_targets(b, topic) == PLX_ERR_NOTFOUND);
        memset(data, 0x5a, len);
        assert(plx_pub(b, topic, data, len) == PLX_OK);
        assert(plx_set(a, topic, data, len, 0) == PLX_OK);
        assert(plx_pub(b, topic, data, len + 1u) == PLX_ERR_INVAL);
        assert(plx_set(a, topic, data, len + 1u, 0) ==
               (len == 4096u ? PLX_ERR_LIMIT : PLX_ERR_INVAL));
        plx_snapshot_t snap;
        char copy[4096];
        assert(plx_snapshot(a, topic, copy, sizeof(copy), &snap) == PLX_OK);
        assert(snap.len == len && !memcmp(copy, data, len));
    }
    assert(plx_topic_init_small(a, "tiny", 64) == PLX_OK);
    assert(plx_set(b, "tiny", data, 65, 0) == PLX_ERR_INVAL);
    assert(plx_set(b, "tiny", data, 1, 0) == PLX_OK);
    assert(plx_pub(b, "tiny", data, 65) == PLX_ERR_INVAL);
    assert(plx_topic_init(a, "wide", 32768) == PLX_OK);
    assert(plx_pub(b, "wide", data, 1) == PLX_OK);
    assert(plx_topic_init(b, "wide", 32768) == PLX_OK);
    assert(plx_topic_init(b, "wide", 65536) == PLX_ERR_INVAL);
    assert(plx_topic_init_small(a, "pin", 64) == PLX_OK);
    int sub = plx_sub(b, "pin", receive, NULL);
    assert(sub > 0 && plx_pub(b, "pin", data, 1) == PLX_OK);
    assert(plx_unsubscribe(b, sub) == PLX_OK);
    assert(plx_topic_targets(b, "pin") == 0);
    plx_close(a);
    plx_close(b);
}

int main(int argc, char **argv)
{
    if (argc == 2 && !strcmp(argv[1], "timer-only")) {
        timer_only();
        return 0;
    }
    timer_only();
    self_delivery();
    resume_batches(3);
    resume_batches(160);
    busy_loop();
    capacities();
    puts("loop ok: timers, stop/resume, SET ACK, fairness, automatic capacity and shared writers");
    return 0;
}
