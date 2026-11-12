/*
 * 创建日期: 2026-11-10
 * 功能: perfRX 接收测试报文并统计单向延迟分布与接收吞吐。
 * 历史:
 *   2026-11-10 新增延迟与吞吐对比 perf demo 的接收端。
 *   2026-11-11 支持单进程多 topic：每个 topic 独占一个 plx 上下文并各自
 *              维护延迟直方图，输出逐 topic 明细与汇总统计。
 */

#include "perf_common.h"

#include <inttypes.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define PERF_POLL_SLICE_MS 100
#define PERF_IDLE_BLOCK_MS 1
#define PERF_SPIN_PASSES 2000u
#define PERF_LATENCY_BUCKETS 100001u

/* 单个 topic 的接收状态：上下文、延迟直方图与序列统计。 */
typedef struct perf_rx_topic_s {
    plx_ctx_t *plx;
    const char *name;
    uint64_t *latency_buckets;
    uint64_t packets;
    uint64_t bytes;
    uint64_t first_packet_ns;
    uint64_t latency_samples;
    uint64_t total_latency_ns;
    uint64_t min_latency_ns;
    uint64_t max_latency_ns;
    uint64_t seq_gaps;
    uint64_t out_of_order;
    uint64_t malformed;
    uint64_t time_errors;
    uint64_t over_limit;
    uint64_t last_seq;
    bool have_last_seq;
    bool done;
    bool valid;
    bool subscribed;
} perf_rx_topic_t;

/* 回调：校验报文头，累计所属 topic 的延迟直方图和序列统计。 */
static void perf_rx_callback(plx_msg_t *msg, void *user_data)
{
    perf_header_t header;
    perf_rx_topic_t *state = NULL;
    const uint8_t *frame = NULL;
    uint64_t now_ns = 0ull;
    uint64_t latency_ns = 0ull;
    uint32_t bucket_index = 0u;

    if (user_data == NULL) {
        goto out;
    }
    state = (perf_rx_topic_t *)user_data;
    if (msg == NULL) {
        state->malformed++;
        state->valid = false;
        goto out;
    }

    (void)memset(&header, 0, sizeof(header)); /* 返回值仅为目标指针，无需检查 */
    if ((msg->data == NULL) || (msg->len < PERF_HEADER_SIZE)) {
        state->malformed++;
        state->valid = false;
        goto out;
    }
    frame = (const uint8_t *)msg->data;
    (void)memcpy(&header, frame, sizeof(header)); /* 源缓冲区已校验，长度固定 */
    if ((header.magic != PERF_MAGIC) || (header.version != PERF_VERSION) ||
        (header.payload_size != msg->len)) {
        state->malformed++;
        state->valid = false;
        goto out;
    }

    if (header.flags == PERF_FLAG_END) {
        if (header.payload_size != PERF_HEADER_SIZE) {
            state->malformed++;
            state->valid = false;
            goto out;
        }
        state->done = true;
        goto out;
    }
    if (header.flags != PERF_FLAG_DATA) {
        state->malformed++;
        state->valid = false;
        goto out;
    }

    if (header.seq == 0u) {
        state->malformed++;
        state->valid = false;
        goto out;
    }
    if (state->have_last_seq == true) {
        if (header.seq <= state->last_seq) {
            state->out_of_order++;
        } else if (header.seq > (state->last_seq + 1u)) {
            state->seq_gaps += header.seq - state->last_seq - 1u;
        }
    }
    state->last_seq = header.seq;
    state->have_last_seq = true;

    now_ns = perf_clock_now_ns();
    if ((state->packets == 0u) && (now_ns != 0ull)) {
        state->first_packet_ns = now_ns;
    }
    if ((now_ns == 0ull) || (header.tx_ns == 0ull) || (now_ns < header.tx_ns)) {
        state->time_errors++;
        state->valid = false;
    } else {
        latency_ns = now_ns - header.tx_ns;
        state->latency_samples++;
        state->total_latency_ns += latency_ns;
        if ((state->latency_samples == 1u) ||
            (latency_ns < state->min_latency_ns)) {
            state->min_latency_ns = latency_ns;
        }
        if (latency_ns > state->max_latency_ns) {
            state->max_latency_ns = latency_ns;
        }
        bucket_index = (uint32_t)(latency_ns / 1000ull);
        if (bucket_index >= PERF_LATENCY_BUCKETS) {
            state->over_limit++;
            bucket_index = PERF_LATENCY_BUCKETS - 1u;
        }
        state->latency_buckets[bucket_index]++;
    }

    state->packets++;
    state->bytes += (uint64_t)msg->len;
    if ((state->malformed == 0u) && (state->time_errors == 0u)) {
        state->valid = true;
    }

out:
    return;
}

/* 从 1 微秒直方图估算分位延迟；total 为有效延迟样本数。 */
static uint64_t perf_percentile_ns(const uint64_t *buckets, uint64_t total,
                                  uint32_t percent)
{
    uint64_t target = 0u;
    uint64_t cumulative = 0u;
    uint64_t result = 0u;
    uint32_t index = 0u;

    if ((buckets == NULL) || (total == 0u)) {
        result = 0u;
        goto out;
    }
    target = ((total * (uint64_t)percent) + 99u) / 100u;
    if (target == 0u) {
        target = 1u;
    }

    for (index = 0u; index < PERF_LATENCY_BUCKETS; index++) {
        cumulative += buckets[index];
        if (cumulative >= target) {
            result = (uint64_t)index * 1000ull;
            break;
        }
    }

out:
    return result;
}

/*
 * 功能：打印单个 topic 的接收统计行。
 * 入参 state：topic 接收状态，不得为空。
 * 返回值：无。
 * 备注：字段名与单 topic 版本的 perf_rx 行保持一致，便于脚本复用。
 */
static void perf_rx_print_topic(const perf_rx_topic_t *state)
{
    uint64_t elapsed_ns = 0ull;
    uint64_t end_ns = 0ull;
    double actual_pps = 0.0;
    double throughput_mbps = 0.0;
    double avg_latency_us = 0.0;

    if (state == NULL) {
        goto out;
    }
    end_ns = perf_clock_now_ns();
    if ((end_ns > state->first_packet_ns) && (state->first_packet_ns != 0ull)) {
        elapsed_ns = end_ns - state->first_packet_ns;
        actual_pps = (double)state->packets /
                     ((double)elapsed_ns / 1000000000.0);
        throughput_mbps = ((double)state->bytes * 8.0 * 1000.0) /
                          (double)elapsed_ns;
    }
    if (state->latency_samples > 0u) {
        avg_latency_us = (double)state->total_latency_ns /
                         (double)state->latency_samples / 1000.0;
    }

    (void)printf("perf_rx_topic topic=%s packets=%" PRIu64 " bytes=%" PRIu64
                 " actual_pps=%.3f throughput_mbps=%.3f"
                 " min_latency_us=%.3f avg_latency_us=%.3f"
                 " p50_latency_us=%.3f p95_latency_us=%.3f"
                 " p99_latency_us=%.3f max_latency_us=%.3f"
                 " seq_gaps=%" PRIu64 " out_of_order=%" PRIu64
                 " malformed=%" PRIu64 " time_errors=%" PRIu64
                 " over_limit=%" PRIu64 " done=%d valid=%d\n",
                 state->name, state->packets, state->bytes, actual_pps,
                 throughput_mbps,
                 (state->latency_samples > 0u) ?
                     ((double)state->min_latency_ns / 1000.0) : 0.0,
                 avg_latency_us,
                 (double)perf_percentile_ns(state->latency_buckets,
                                            state->latency_samples, 50u) / 1000.0,
                 (double)perf_percentile_ns(state->latency_buckets,
                                            state->latency_samples, 95u) / 1000.0,
                 (double)perf_percentile_ns(state->latency_buckets,
                                            state->latency_samples, 99u) / 1000.0,
                 (double)state->max_latency_ns / 1000.0,
                 state->seq_gaps, state->out_of_order, state->malformed,
                 state->time_errors, state->over_limit,
                 state->done ? 1 : 0, state->valid ? 1 : 0);
    /* 输出失败不改变接收统计结果 */

out:
    return;
}

/*
 * 功能：perfRX 入口，等待数据帧和结束帧并输出延迟、吞吐与序列统计。
 * 入参 argc：命令行参数个数；argv：命令行参数数组。
 * 返回值：0 表示收到结束帧且数据有效；1 表示参数、等待或接收失败。
 * 备注：--rate 仅用于配置展示；--topics 的每个 topic 各用一个 plx 上下文，
 *       因为库对单个上下文只允许一个订阅。
 */
int main(int argc, char **argv)
{
    perf_args_t args;
    perf_rx_topic_t topics[PERF_TOPICS_MAX];
    uint64_t *aggregate = NULL;
    uint64_t *buckets = NULL;
    uint64_t start_ns = 0ull;
    uint64_t end_ns = 0ull;
    uint64_t deadline_ns = 0ull;
    uint64_t now_ns = 0ull;
    uint64_t elapsed_ns = 0ull;
    uint64_t first_packet_ns = 0ull;
    uint64_t total_packets = 0u;
    uint64_t total_bytes = 0u;
    uint64_t total_samples = 0u;
    uint64_t total_latency_ns = 0u;
    uint64_t total_gaps = 0u;
    uint64_t total_out_of_order = 0u;
    uint64_t total_malformed = 0u;
    uint64_t total_time_errors = 0u;
    uint64_t total_over_limit = 0u;
    uint64_t min_latency_ns = UINT64_MAX;
    uint64_t max_latency_ns = 0u;
    uint32_t prepared = 0u;
    uint32_t done_count = 0u;
    uint32_t index = 0u;
    uint32_t bucket = 0u;
    uint32_t handled = 0u;
    uint32_t idle_passes = 0u;
    uint32_t block_index = 0u;
    int block_target = PERF_IDLE_BLOCK_MS;
    uint64_t remaining_ms = 0ull;
    int parse_status = PERF_OK;
    int subscribe_status = PLX_OK;
    int poll_status = PLX_OK;
    int unsubscribe_status = PLX_OK;
    int result = 0;
    bool failed = false;
    bool all_valid = true;
    double actual_pps = 0.0;
    double throughput_mbps = 0.0;
    double avg_latency_us = 0.0;

    perf_args_init(&args);
    parse_status = perf_args_parse(argc, argv, &args);
    if (parse_status == PERF_HELP) {
        perf_args_print_usage(argv[0]);
        goto out;
    }
    if (parse_status != PERF_OK) {
        perf_args_print_usage(argv[0]);
        result = 1;
        goto out;
    }

    (void)memset(topics, 0, sizeof(topics)); /* 返回值仅为目标指针，无需检查 */
    aggregate = (uint64_t *)calloc((size_t)PERF_LATENCY_BUCKETS,
                                   sizeof(uint64_t));
    if (aggregate == NULL) {
        (void)fprintf(stderr, "perfRX: calloc aggregate histogram failed\n");
        /* 错误输出失败不改变退出状态 */
        result = 1;
        goto mem_fail;
    }

    for (index = 0u; index < args.topic_count; index++) {
        topics[index].name = args.topics[index];
        topics[index].min_latency_ns = UINT64_MAX;
        topics[index].plx = plx_open(NULL);
        if (topics[index].plx == NULL) {
            (void)fprintf(stderr, "perfRX: plx_open failed for topic %s\n",
                          topics[index].name);
            /* 错误输出失败不改变退出状态 */
            failed = true;
            goto subscribe_fail;
        }
        buckets = (uint64_t *)calloc((size_t)PERF_LATENCY_BUCKETS,
                                     sizeof(uint64_t));
        if (buckets == NULL) {
            (void)fprintf(stderr, "perfRX: calloc latency histogram failed\n");
            /* 错误输出失败不改变退出状态 */
            failed = true;
            goto subscribe_fail;
        }
        topics[index].latency_buckets = buckets;
        buckets = NULL;
        prepared = index + 1u;

        subscribe_status = plx_subscribe(topics[index].plx,
                                         topics[index].name,
                                         perf_rx_callback, &topics[index]);
        if (subscribe_status != 1) {
            (void)fprintf(stderr, "perfRX: plx_subscribe failed for %s: %d\n",
                          topics[index].name, subscribe_status);
            /* 错误输出失败不改变退出状态 */
            failed = true;
            goto subscribe_fail;
        }
        topics[index].subscribed = true;
    }

    start_ns = perf_clock_now_ns();
    if (start_ns == 0ull) {
        (void)fprintf(stderr, "perfRX: clock_gettime failed\n");
        /* 错误输出失败不改变退出状态 */
        failed = true;
        goto clock_fail;
    }
    deadline_ns = start_ns + ((uint64_t)args.timeout_ms * 1000000ull);

    (void)printf("PERF_RX_READY topic=%s topics=%u timeout_ms=%u rate_pps=%u"
                 " payload_size=%u\n",
                 topics[0].name, (unsigned int)args.topic_count,
                 (unsigned int)args.timeout_ms, (unsigned int)args.rate_pps,
                 (unsigned int)args.payload_size);
    /* 输出失败不改变接收流程 */
    (void)fflush(stdout); /* 输出失败不影响接收流程 */

    /* 轮询所有上下文：数据流动时无阻塞自旋，长时间空转才短暂阻塞省 CPU。 */
    while (failed == false) {
        done_count = 0u;
        handled = 0u;
        for (index = 0u; index < args.topic_count; index++) {
            poll_status = plx_poll(topics[index].plx, 0);
            if (poll_status < 0) {
                (void)fprintf(stderr, "perfRX: plx_poll failed on %s: %d\n",
                              topics[index].name, poll_status);
                /* 错误输出失败不改变退出状态 */
                failed = true;
                break;
            }
            if (poll_status > 0) {
                handled++;
            }
            if (topics[index].done == true) {
                done_count++;
            }
        }
        if ((failed == true) || (done_count == args.topic_count)) {
            break;
        }

        now_ns = perf_clock_now_ns();
        if (now_ns == 0ull) {
            failed = true;
            break;
        }
        if (now_ns >= deadline_ns) {
            (void)fprintf(stderr, "perfRX: timeout waiting for end frame\n");
            /* 错误输出失败不改变退出状态 */
            failed = true;
            break;
        }

        if (handled > 0u) {
            idle_passes = 0u;
            continue;
        }
        if (idle_passes < PERF_SPIN_PASSES) {
            idle_passes++;
            continue;
        }

        /* 连续空转达到阈值后短暂阻塞以让出 CPU。库的轮询接口按上下文工作且
         * 精度为毫秒，多上下文时阻塞在单个上下文上会让其它上下文的数据最多
         * 多等一个阻塞窗口，因此仅在单上下文场景启用阻塞；多上下文继续保持
         * 无阻塞轮询，用 CPU 换确定的低延迟。 */
        if (args.topic_count > 1u) {
            continue;
        }

        block_target = PERF_IDLE_BLOCK_MS;
        if (deadline_ns > now_ns) {
            remaining_ms = (deadline_ns - now_ns) / 1000000ull;
            if (remaining_ms < (uint64_t)block_target) {
                block_target = (remaining_ms == 0ull) ? 1 : (int)remaining_ms;
            }
        }
        poll_status = plx_poll(topics[block_index % args.topic_count].plx,
                               block_target);
        if (poll_status < 0) {
            (void)fprintf(stderr, "perfRX: plx_poll failed: %d\n", poll_status);
            /* 错误输出失败不改变退出状态 */
            failed = true;
            break;
        }
        block_index++;
    }

    end_ns = perf_clock_now_ns();
    if (end_ns == 0ull) {
        failed = true;
    }

    for (index = 0u; index < prepared; index++) {
        perf_rx_print_topic(&topics[index]);
        total_packets += topics[index].packets;
        total_bytes += topics[index].bytes;
        total_samples += topics[index].latency_samples;
        total_latency_ns += topics[index].total_latency_ns;
        total_gaps += topics[index].seq_gaps;
        total_out_of_order += topics[index].out_of_order;
        total_malformed += topics[index].malformed;
        total_time_errors += topics[index].time_errors;
        total_over_limit += topics[index].over_limit;
        if ((topics[index].latency_samples > 0u) &&
            (topics[index].min_latency_ns < min_latency_ns)) {
            min_latency_ns = topics[index].min_latency_ns;
        }
        if (topics[index].max_latency_ns > max_latency_ns) {
            max_latency_ns = topics[index].max_latency_ns;
        }
        if ((first_packet_ns == 0ull) ||
            ((topics[index].first_packet_ns != 0ull) &&
             (topics[index].first_packet_ns < first_packet_ns))) {
            first_packet_ns = topics[index].first_packet_ns;
        }
        if ((topics[index].done != true) || (topics[index].valid != true)) {
            all_valid = false;
        }
        for (bucket = 0u; bucket < PERF_LATENCY_BUCKETS; bucket++) {
            aggregate[bucket] += topics[index].latency_buckets[bucket];
        }
    }

    if ((end_ns > first_packet_ns) && (first_packet_ns != 0ull)) {
        elapsed_ns = end_ns - first_packet_ns;
        actual_pps = (double)total_packets / ((double)elapsed_ns / 1000000000.0);
        throughput_mbps = ((double)total_bytes * 8.0 * 1000.0) /
                          (double)elapsed_ns;
    }
    if (total_samples > 0u) {
        avg_latency_us = (double)total_latency_ns / (double)total_samples /
                         1000.0;
    }

    (void)printf("perf_rx packets=%" PRIu64 " bytes=%" PRIu64
                 " elapsed_ns=%" PRIu64 " actual_pps=%.3f"
                 " throughput_mbps=%.3f min_latency_us=%.3f"
                 " avg_latency_us=%.3f p50_latency_us=%.3f"
                 " p95_latency_us=%.3f p99_latency_us=%.3f"
                 " max_latency_us=%.3f seq_gaps=%" PRIu64
                 " out_of_order=%" PRIu64 " malformed=%" PRIu64
                 " time_errors=%" PRIu64 " over_limit=%" PRIu64
                 " done=%d valid=%d topics=%u\n",
                 total_packets, total_bytes, elapsed_ns, actual_pps,
                 throughput_mbps,
                 (total_samples > 0u) ? ((double)min_latency_ns / 1000.0) : 0.0,
                 avg_latency_us,
                 (double)perf_percentile_ns(aggregate, total_samples, 50u) /
                     1000.0,
                 (double)perf_percentile_ns(aggregate, total_samples, 95u) /
                     1000.0,
                 (double)perf_percentile_ns(aggregate, total_samples, 99u) /
                     1000.0,
                 (double)max_latency_ns / 1000.0,
                 total_gaps, total_out_of_order, total_malformed,
                 total_time_errors, total_over_limit,
                 (done_count == args.topic_count) ? 1 : 0,
                 all_valid ? 1 : 0, (unsigned int)args.topic_count);
    /* 输出失败不改变接收统计结果 */

    if (failed == true) {
        goto clock_fail;
    }
    goto cleanup_subscription;

mem_fail:
    goto cleanup_bucket;
clock_fail:
    goto cleanup_subscription;

cleanup_subscription:
    for (index = 0u; index < prepared; index++) {
        if ((topics[index].plx != NULL) && (topics[index].subscribed == true)) {
            unsubscribe_status = plx_unsubscribe(topics[index].plx, 1);
            if (unsubscribe_status != PLX_OK) {
                failed = true;
            }
            topics[index].subscribed = false;
        }
    }
subscribe_fail:
    for (index = 0u; index < prepared; index++) {
        if (topics[index].plx != NULL) {
            (void)plx_close(topics[index].plx); /* 关闭失败无法恢复，忽略返回值 */
            topics[index].plx = NULL;
        }
        if (topics[index].latency_buckets != NULL) {
            free(topics[index].latency_buckets);
            topics[index].latency_buckets = NULL;
        }
    }
    if (buckets != NULL) {
        free(buckets);
        buckets = NULL;
    }
cleanup_bucket:
    if (aggregate != NULL) {
        free(aggregate);
        aggregate = NULL;
    }
out:
    if (parse_status == PERF_OK) {
        if (failed == true) {
            result = 1;
        }
        if ((done_count != args.topic_count) || (all_valid != true)) {
            result = 1;
        }
    }

    return result;
}
