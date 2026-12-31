/* 2026-12-30 | v0.7 | Two-device demo for examples/a.conf and b.conf.
 * A publishes two 256-byte topics, B echoes the pose stamp on its own topic.
 * Only A computes RTT, using its own monotonic clock. */
#include "plexus/plexus.h"
#include <inttypes.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#define SAMPLES 10000u

typedef struct pair_payload_s {
    uint64_t run;
    uint64_t seq;
    uint64_t stamp;
    uint8_t pad[232];
} pair_payload_t;

typedef struct pair_state_s {
    plx_ctx_t *ctx;
    uint64_t run, last, rate, count;
    uint64_t rtt[SAMPLES];
    bool origin, failed;
} pair_state_t;

static uint64_t now_ns(void)
{
    struct timespec t;
    uint64_t ns = 0u;

    if (!clock_gettime(CLOCK_MONOTONIC, &t)) {
        ns = (uint64_t)t.tv_sec * 1000000000u + t.tv_nsec;
    }
    return ns;
}

static int compare(const void *x, const void *y)
{
    uint64_t a = *(const uint64_t *)x, b = *(const uint64_t *)y;
    return (a > b) - (a < b);
}

static void on_value(plx_msg_t *msg, void *arg)
{
    pair_state_t *s = arg;
    pair_payload_t v;
    uint64_t now = now_ns();

    if (msg->len != sizeof(v)) {
        s->failed = true;
        goto out;
    }
    memcpy(&v, msg->data, sizeof(v));
    if (s->origin) {
        if (v.run == s->run && v.seq > s->last && v.seq <= SAMPLES && now >= v.stamp) {
            s->last = v.seq;
            s->rtt[s->count++] = now - v.stamp;
        }
    } else if (!strcmp(msg->topic, "imu.rate")) {
        s->rate++;
    } else {
        s->count++;
        s->last = v.seq;
        s->failed = plx_pub(s->ctx, "controller.status", &v, sizeof(v)) != PLX_OK;
    }
out:
    return;
}

static bool run_origin(pair_state_t *s)
{
    pair_payload_t v = {0};
    struct timespec delay = {0, 200000};
    uint64_t deadline;
    bool ok = false;

    v.run = s->run;
    for (v.seq = 1u; v.seq <= SAMPLES; v.seq++) {
        v.stamp = now_ns();
        if (plx_pub(s->ctx, "imu.pose", &v, sizeof(v)) != PLX_OK ||
            plx_pub(s->ctx, "imu.rate", &v, sizeof(v)) != PLX_OK ||
            plx_poll(s->ctx, 0) < 0 || s->failed) {
            goto out;
        }
        (void)nanosleep(&delay, NULL);
    }
    deadline = now_ns() + UINT64_C(3000000000);
    while (s->last != SAMPLES && now_ns() < deadline) {
        if (plx_poll(s->ctx, 100) < 0 || s->failed) {
            goto out;
        }
    }
    if (s->count) {
        qsort(s->rtt, s->count, sizeof(s->rtt[0]), compare);
        printf("A published_pairs=%u echoes=%" PRIu64 " final=%" PRIu64
               " RTT_p50_us=%.1f RTT_p99_us=%.1f\n", SAMPLES, s->count, s->last,
               s->rtt[(s->count - 1) / 2] / 1000.0, s->rtt[(s->count * 99 - 1) / 100] / 1000.0);
    }
    ok = s->last == SAMPLES;
out:
    return ok;
}

/* Start B before A. Both processes exit after the final pose or a timeout. */
int main(int argc, char **argv)
{
    static pair_state_t state;
    plx_snapshot_t snap;
    pair_payload_t current;
    uint64_t deadline;
    int result = 1;

    if (argc != 2 || (strcmp(argv[1], "a") && strcmp(argv[1], "b"))) {
        fprintf(stderr, "usage: plxsync a|b\n");
        goto out;
    }
    state.origin = !strcmp(argv[1], "a");
    state.run = now_ns();
    state.ctx = plx_open(NULL);
    if (!state.ctx) {
        goto out;
    }
    if (state.origin) {
        if (plx_topic_init(state.ctx, "imu.pose", 65536) == PLX_OK &&
            plx_topic_init(state.ctx, "imu.rate", 65536) == PLX_OK &&
            plx_subscribe(state.ctx, "controller.status", on_value, &state) > 0 && run_origin(&state)) {
            result = 0;
        }
    } else {
        if (plx_topic_init(state.ctx, "controller.status", 65536) != PLX_OK ||
            plx_subscribe(state.ctx, "imu.pose", on_value, &state) <= 0 ||
            plx_subscribe(state.ctx, "imu.rate", on_value, &state) <= 0) {
            goto out;
        }
        puts("B ready, start plxsync a within 60 seconds");
        (void)fflush(stdout);
        deadline = now_ns() + UINT64_C(60000000000);
        while (now_ns() < deadline && state.last != SAMPLES) {
            if (plx_poll(state.ctx, 250) < 0 || state.failed) {
                goto out;
            }
        }
        if (state.last == SAMPLES && !plx_snapshot(state.ctx, "imu.pose", &current, sizeof(current), &snap)) {
            printf("B pose=%" PRIu64 " rate=%" PRIu64 " final=%" PRIu64 " age_estimate_us=%" PRIu64 "\n",
                   state.count, state.rate, state.last, snap.age_ns / 1000u);
            result = 0;
        }
    }
out:
    if (result != 0) {
        fprintf(stderr, "plxsync failed: check configuration, leases, topics and peer process\n");
    }
    plx_close(state.ctx);
    return result;
}
