/*
 * 文件：regress_fanout.c
 * 创建日期：2026-12-22
 * 功能：真实进程扇出验收：N 个独立订阅进程在同一 topic 上同步就绪，
 *       发布者发布最终序号后，每个进程必须实际收到并通过完整性校验。
 * 用法：regress_fanout sub <topic> <id> <expect_final> <timeout_ms>
 *       regress_fanout pub <topic> <rate> <duration_ms>
 * 退出码：订阅者 0=收到最终值且完整，2=超时或校验失败，3=初始化失败。
 * 历史:
 *   2026-12-22 新增多进程扇出验收回归。
 *   2026-12-28 按新版 doc/coding-standards.md 统一结构体标签、变量声明、退出码宏与函数注释。
 */
#define _GNU_SOURCE
#include <plexus/plexus.h>

#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#define TOPIC_SIZE 4194304u
#define PAYLOAD_MAGIC 0x504C4631u
#define FLAG_FINAL 1u
#define FANOUT_EXIT_OK 0
#define FANOUT_EXIT_FAIL 2
#define FANOUT_EXIT_INIT 3
#define FANOUT_EXIT_IO 4

typedef struct sub_state_s {
    uint64_t delivered;
    uint64_t last_seq;
    uint64_t integrity_errors;
    uint64_t max_lat_us;
    int final_seen;
    uint64_t final_seq;
} rx_state_t;

static uint64_t now_ns(void)
{
    struct timespec ts;

    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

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

static void build_payload(uint8_t *buf, size_t size, uint64_t seq, uint32_t flags,
                          uint64_t ts)
{
    uint32_t magic = PAYLOAD_MAGIC;
    uint32_t len = (uint32_t)size;
    uint32_t crc = 0;
    size_t i = 0;

    memset(buf, 0, size);
    memcpy(buf + 0, &magic, 4);
    memcpy(buf + 4, &flags, 4);
    memcpy(buf + 8, &seq, 8);
    memcpy(buf + 16, &ts, 8);
    memcpy(buf + 24, &len, 4);
    for (i = 32u; i < size; i++) {
        buf[i] = (uint8_t)((seq + i * 17u) & 0xFFu);
    }
    crc = crc32_of(buf + 32u, size - 32u);
    memcpy(buf + 28, &crc, 4);
}

static int verify_payload(const uint8_t *buf, size_t size, uint64_t *seq,
                          uint32_t *flags, uint64_t *ts)
{
    uint32_t magic = 0, len = 0, crc = 0;
    size_t i = 0;

    if (size < 32u) {
        return FANOUT_EXIT_OK;
    }
    memcpy(&magic, buf + 0, 4);
    memcpy(flags, buf + 4, 4);
    memcpy(seq, buf + 8, 8);
    memcpy(ts, buf + 16, 8);
    memcpy(&len, buf + 24, 4);
    memcpy(&crc, buf + 28, 4);
    if (magic != PAYLOAD_MAGIC || len != (uint32_t)size) {
        return FANOUT_EXIT_OK;
    }
    for (i = 32u; i < size; i++) {
        if (buf[i] != (uint8_t)((*seq + i * 17u) & 0xFFu)) {
            return FANOUT_EXIT_OK;
        }
    }
    return crc == crc32_of(buf + 32u, size - 32u);
}

static void on_msg(plx_msg_t *msg, void *user_data)
{
    rx_state_t *st = (rx_state_t *)user_data;
    uint64_t seq = 0, ts = 0, lat = 0;
    uint32_t flags = 0;

    st->delivered++;
    if (!verify_payload((const uint8_t *)msg->data, msg->len, &seq, &flags, &ts)) {
        st->integrity_errors++;
        return;
    }
    st->last_seq = seq;
    lat = now_ns() > ts ? now_ns() - ts : 0;
    if (lat / 1000u > st->max_lat_us) {
        st->max_lat_us = lat / 1000u;
    }
    if ((flags & FLAG_FINAL) != 0u) {
        st->final_seen = 1;
        st->final_seq = seq;
    }
}

static int run_sub(const char *topic, int id, int expect_final, int timeout_ms)
{
    plx_ctx_t *plx = NULL;
    rx_state_t st;
    uint64_t deadline = 0;
    int rv = 0;
    int rc = FANOUT_EXIT_FAIL;

    memset(&st, 0, sizeof(st));
    plx = plx_open(NULL);
    if (plx == NULL || plx_topic_init(plx, topic, TOPIC_SIZE) != PLX_OK) {
        printf("SUB_FAIL id=%d err=init\n", id);
        return FANOUT_EXIT_INIT;
    }
    if (plx_subscribe(plx, topic, on_msg, &st) <= 0) {
        printf("SUB_FAIL id=%d err=subscribe\n", id);
        plx_close(plx);
        return FANOUT_EXIT_INIT;
    }
    printf("READY id=%d\n", id);
    fflush(stdout);
    deadline = now_ns() + (uint64_t)timeout_ms * 1000000ull;
    while (now_ns() < deadline) {
        rv = plx_poll(plx, 200);
        if (rv < 0) {
            printf("SUB_ERROR id=%d rv=%d\n", id, rv);
            plx_close(plx);
            return FANOUT_EXIT_IO;
        }
        if (expect_final && st.final_seen) {
            break;
        }
    }
    printf("SUB id=%d delivered=%" PRIu64 " last_seq=%" PRIu64
           " final=%d final_seq=%" PRIu64 " integrity_errors=%" PRIu64
           " max_lat_us=%" PRIu64 "\n",
           id, st.delivered, st.last_seq, st.final_seen, st.final_seq,
           st.integrity_errors, st.max_lat_us);
    fflush(stdout);
    if (expect_final) {
        rc = (st.final_seen && st.integrity_errors == 0) ? 0 : 2;
    } else if (st.delivered == 0 || st.integrity_errors != 0) {
        rc = 2;
    } else {
        rc = 0;
    }
    plx_close(plx);
    return rc;
}

static int run_pub(const char *topic, long rate, int duration_ms)
{
    plx_ctx_t *plx = NULL;
    uint8_t buf[256];
    uint64_t start = 0, next = 0, seq = 0;
    long interval_ns = rate > 0 ? 1000000000L / rate : 0L;
    uint64_t now = 0;
    uint64_t wait = 0;
    struct timespec ts;
    int rc = 1;

    memset(&ts, 0, sizeof(ts));

    plx = plx_open(NULL);
    if (plx == NULL || plx_topic_init(plx, topic, TOPIC_SIZE) != PLX_OK) {
        fprintf(stderr, "pub open/topic_init failed\n");
        return FANOUT_EXIT_FAIL;
    }
    start = now_ns();
    next = start;
    while ((now_ns() - start) / 1000000ull < (uint64_t)duration_ms) {
        seq++;
        build_payload(buf, sizeof(buf), seq, 0u, now_ns());
        if (plx_pub(plx, topic, buf, sizeof(buf)) != PLX_OK) {
            fprintf(stderr, "pub failed seq=%" PRIu64 "\n", seq);
            plx_close(plx);
            return FANOUT_EXIT_FAIL;
        }
        if (interval_ns > 0) {
            next += (uint64_t)interval_ns;
            for (;;) {
                now = now_ns();
                if (now >= next) {
                    break;
                }
                wait = next - now;
                ts.tv_sec = (time_t)(wait / 1000000000ull);
                ts.tv_nsec = (long)(wait % 1000000000ull);
                nanosleep(&ts, NULL);
            }
        }
    }
    seq++;
    build_payload(buf, sizeof(buf), seq, FLAG_FINAL, now_ns());
    if (plx_pub(plx, topic, buf, sizeof(buf)) != PLX_OK) {
        fprintf(stderr, "final pub failed\n");
        plx_close(plx);
        return FANOUT_EXIT_FAIL;
    }
    printf("PUB publishes=%" PRIu64 " final_seq=%" PRIu64 "\n", seq, seq);
    fflush(stdout);
    rc = 0;
    plx_close(plx);
    return rc;
}

/*
 * 功能：多进程扇出验收回归入口，按角色启动订阅端或发布端。
 * 入参 argc：命令行参数个数。
 * 入参 argv：命令行参数数组，argv[1] 为 sub 或 pub。
 * 返回值：0 表示通过；非 0 表示失败或参数错误。
 */
int main(int argc, char **argv)
{
    if (argc < 3) {
        fprintf(stderr, "usage: %s sub|pub ...\n", argv[0]);
        return FANOUT_EXIT_FAIL;
    }
    if (strcmp(argv[1], "sub") == 0) {
        if (argc < 6) {
            fprintf(stderr, "usage: %s sub <topic> <id> <expect_final> <timeout_ms>\n",
                    argv[0]);
            return FANOUT_EXIT_FAIL;
        }
        return run_sub(argv[2], atoi(argv[3]), atoi(argv[4]), atoi(argv[5]));
    }
    if (strcmp(argv[1], "pub") == 0) {
        if (argc < 5) {
            fprintf(stderr, "usage: %s pub <topic> <rate> <duration_ms>\n", argv[0]);
            return FANOUT_EXIT_FAIL;
        }
        return run_pub(argv[2], strtol(argv[3], NULL, 10), atoi(argv[4]));
    }
    fprintf(stderr, "unknown role %s\n", argv[1]);
    return FANOUT_EXIT_FAIL;
}
