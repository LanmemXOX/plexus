/* One process per endpoint in the loopback fabric. The default profile
 * includes a monotonic timestamp. Four-byte states omit the latency probe. */
#define _POSIX_C_SOURCE 200809L
#include "plexus/plexus.h"

#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

typedef struct value_s {
    uint32_t source, index, phase, seq;
    uint64_t stamp, check;
} value_t;

typedef struct bench_s {
    unsigned first, count, width, total, hot;
    unsigned phase, rounds, live, received, final, skipped, errors, commands;
    unsigned *last;
    unsigned hist[128];
    char (*names)[PLX_MAX_TOPIC + 1u];
} bench_t;

static uint64_t now_ns(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000u + ts.tv_nsec;
}

static void until(uint64_t deadline)
{
    struct timespec ts = {(time_t)(deadline / 1000000000u), (long)(deadline % 1000000000u)};
    clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &ts, NULL);
}

#ifdef PLX_FABRIC_TINY
#define TOPIC_CAPACITY 4u
typedef uint32_t payload_t;

/* 8 bits for source, 13 for topic, 3 for phase and 8 for sequence. */
static payload_t encode(unsigned source, unsigned index, unsigned phase, unsigned seq)
{
    if (source > 255u || index > 8191u || phase > 7u || seq > 255u) {
        abort();
    }
    return (source << 24) | (index << 11) | (phase << 8) | seq;
}

static int decode(value_t *v, const void *data)
{
    payload_t bits;
    memcpy(&bits, data, sizeof(bits));
    *v = (value_t){bits >> 24, (bits >> 11) & 8191u, (bits >> 8) & 7u, bits & 255u, 0, 0};
    return 1;
}
#else
#define TOPIC_CAPACITY 64u
typedef value_t payload_t;

static uint64_t check(const value_t *v)
{
    return v->stamp ^ ((uint64_t)v->source << 48) ^ ((uint64_t)v->index << 32) ^
           ((uint64_t)v->phase << 16) ^ v->seq;
}

static payload_t encode(unsigned source, unsigned index, unsigned phase, unsigned seq)
{
    value_t v = {source, index, phase, seq, now_ns(), 0};
    v.check = check(&v);
    return v;
}

static int decode(value_t *v, const void *data)
{
    memcpy(v, data, sizeof(*v));
    return v->check == check(v);
}
#endif

static void receive(plx_msg_t *msg, void *arg)
{
    bench_t *b = arg;
    value_t v;
    if (!msg->remote || msg->len != sizeof(payload_t) || !decode(&v, msg->data)) {
        b->errors++;
        return;
    }
    unsigned pos = (v.source - b->first) * b->width + v.index;
    if (v.source < b->first || v.source >= b->first + b->count || v.index >= b->width ||
        strcmp(b->names[pos], msg->topic)) {
        b->errors++;
        return;
    }
    if (v.phase < b->phase) {
        return;
    }
    if (msg->kind == PLX_MSG_SET) {
        if (v.phase != b->phase || v.index || v.seq != 1u || b->last[pos]) {
            b->errors++;
        }
        b->last[pos] = 1u;
        b->commands++;
        return;
    }
    if (v.phase != b->phase || v.index >= b->live || v.seq <= b->last[pos] || v.seq > b->rounds) {
        b->errors++;
        return;
    }
    b->skipped += v.seq - b->last[pos] - 1u;
    b->last[pos] = v.seq;
    b->received++;
    b->final += v.seq == b->rounds;
    if (!v.stamp) {
        return;
    }
    uint64_t age_us = (now_ns() - v.stamp) / 1000u;
    unsigned bucket = 0u;
    /* Four logarithmic bins per doubling, shared across all receivers. */
    while (age_us >= 8u && bucket < 120u) {
        age_us >>= 1;
        bucket += 4u;
    }
    b->hist[bucket + (unsigned)(age_us > 7u ? 7u : age_us)]++;
}

static int setup(plx_ctx_t *ctx, bench_t *b, int source)
{
    b->names = calloc(b->count * b->width, sizeof(*b->names));
    b->last = calloc(b->count * b->width, sizeof(*b->last));
    if (!ctx || !b->last || !b->names) {
        return -1;
    }
    for (unsigned i = 0; i < b->count; i++) {
        char pattern[65];
        const char *suffix = b->width == b->total ? "*" : b->width == b->hot ? "fast/hot/*" : "fast/*";
        snprintf(pattern, sizeof(pattern), "f%02u/%s", b->first + i, suffix);
        if (!source && plx_subscribe(ctx, pattern, receive, b) <= 0) {
            return -2;
        }
        for (unsigned j = 0; j < b->width; ++j) {
            char *name = b->names[i * b->width + j];
            const char *part = j < b->hot ? "fast/hot" : j < b->total / 2u ? "fast/rest" : "slow";
            snprintf(name, 65, "f%02u/%s/%u", b->first + i, part, j);
            if (source && plx_topic_init_small(ctx, name, TOPIC_CAPACITY)) {
                return -3;
            }
        }
    }
    return 0;
}

static int ready(plx_ctx_t *ctx, bench_t *b)
{
    for (unsigned i = 0; i < b->width; ++i) {
        int wanted = 1 + (i < b->width / 2u) + ((b->first & 1u) && i < b->hot);
        if (plx_topic_targets(ctx, b->names[i]) != wanted) {
            return 0;
        }
    }
    return 1;
}

int main(int argc, char **argv)
{
    if (argc != 7) {
        return 2;
    }
    int source = atoi(argv[1]);
    bench_t b = {.first = atoi(argv[2]), .count = atoi(argv[3]), .width = atoi(argv[4]),
                 .total = atoi(argv[5]), .hot = atoi(argv[6])};
    plx_ctx_t *ctx = plx_open(NULL);
    int rc = setup(ctx, &b, source);
    if (rc) {
        fprintf(stderr, "setup failed first=%u status=%d\n", b.first, rc);
        return 3;
    }
    setvbuf(stdout, NULL, _IOLBF, 0);
    puts("ready");
    uint64_t start, window;
    unsigned hz, width;
    while (scanf("%u %u %u %u %" SCNu64 " %" SCNu64, &b.phase, &hz, &b.rounds,
                 &width, &start, &window) == 6) {
        if (!b.phase) {
            printf("%d\n", source ? ready(ctx, &b) : plx_poll(ctx, 0) == 0);
            continue;
        }
        b.live = width < b.width ? width : b.width;
        memset(b.last, 0, b.count * b.width * sizeof(*b.last));
        memset(b.hist, 0, sizeof(b.hist));
        b.received = b.final = b.errors = b.skipped = b.commands = 0u;
        if (source) {
            uint64_t longest = 0u;
            for (unsigned r = 1; r <= b.rounds; ++r) {
                uint64_t due = start + (r - 1u) * UINT64_C(1000000000) / (hz ? hz : 1u);
                until(due);
                for (unsigned j = 0; j < b.live; ++j) {
                    payload_t v = encode(b.first, j, b.phase, r);
                    if (hz) {
                        rc = plx_pub(ctx, b.names[j], &v, sizeof(v));
                    } else {
                        rc = plx_set(ctx, b.names[j], &v, sizeof(v), 3000);
                        if (!rc) {
                            rc = plx_set_wait(ctx, b.names[j], 3000);
                        }
                    }
                    b.errors += rc != 0;
                }
                uint64_t elapsed = now_ns() - due;
                if (elapsed > longest) {
                    longest = elapsed;
                }
            }
            printf("%u %" PRIu64 "\n", b.errors, longest);
        } else {
            while (now_ns() < start + window) {
                if (plx_poll(ctx, 10) < 0) {
                    b.errors++;
                    break;
                }
                if (hz ? b.final == b.count * b.live : b.commands == b.count) {
                    break;
                }
            }
            printf("%u %u %u %u %u", b.errors, b.received, b.final, b.skipped, b.commands);
            for (unsigned i = 0u; i < 128u; i++) {
                printf(" %u", b.hist[i]);
            }
            puts("");
        }
    }
    plx_close(ctx);
    free(b.last);
    free(b.names);
    return 0;
}
