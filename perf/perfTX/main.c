/*
 * 创建日期: 2026-11-10
 * 功能: perfTX 按目标包速和包长发送带单调时间戳的测试报文。
 * 历史:
 *   2026-11-10 新增延迟与吞吐对比 perf demo 的发送端。
 *   2026-11-11 支持单进程多 topic：每个 topic 独占一个 plx 上下文，
 *              限速改为休眠加末段自旋的混合等待。
 */

#include "perf_common.h"

#include <inttypes.h>
#include <sched.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>

#define PERF_TX_TOPIC_MAX PERF_TOPICS_MAX

/* 单个 topic 的发送状态：上下文、限速时刻与独立统计。 */
typedef struct perf_tx_topic_s {
    plx_ctx_t *plx;
    const char *name;
    uint64_t next_target_ns;
    uint64_t seq;
    uint64_t packets;
    uint64_t bytes;
    uint64_t pub_errors;
    bool end_sent;
} perf_tx_topic_t;

/*
 * 功能：在给定 topic 数组中挑选最早到期的发送项。
 * 入参 topics：topic 状态数组；count：数组长度；limit_ns：发送窗口右边界。
 * 返回值：最早到期项的下标；没有可发送项时返回 count。
 * 备注：只有 next_target_ns 未越过窗口右边界时才参与选择。
 */
static uint32_t perf_tx_pick(const perf_tx_topic_t *topics, uint32_t count,
                             uint64_t limit_ns)
{
    uint64_t earliest_ns = UINT64_MAX;
    uint32_t picked = count;
    uint32_t index = 0u;

    for (index = 0u; index < count; index++) {
        if (topics[index].next_target_ns >= limit_ns) {
            continue;
        }
        if (topics[index].next_target_ns < earliest_ns) {
            earliest_ns = topics[index].next_target_ns;
            picked = index;
        }
    }

    return picked;
}

/*
 * 功能：perfTX 入口，按目标速率发送数据帧，最后发送结束帧。
 * 入参 argc：命令行参数个数；argv：命令行参数数组。
 * 返回值：0 表示发送路径完成；1 表示参数、上下文或发送失败。
 * 备注：--size 是包含 32 字节报文头的 payload 总长度；--rate 是每个 topic
 *       各自的目标速率，多 topic 时的总速率为其与 topic 数之积。
 */
int main(int argc, char **argv)
{
    perf_args_t args;
    perf_tx_topic_t topics[PERF_TX_TOPIC_MAX];
    uint8_t payload[PLX_MAX_PAYLOAD];
    perf_header_t header;
    uint64_t start_ns = 0;
    uint64_t end_ns = 0;
    uint64_t interval_ns = 0;
    uint64_t spin_ns = 0;
    uint64_t now_ns = 0;
    uint64_t elapsed_ns = 0;
    uint64_t sent_packets = 0;
    uint64_t sent_bytes = 0;
    uint64_t pub_errors = 0;
    uint64_t end_sent_count = 0;
    uint64_t retry_deadline_ns = 0;
    uint64_t again_deadline_ns = 0;
    uint32_t opened = 0u;
    uint32_t end_retry = 0u;
    uint32_t index = 0u;
    uint32_t picked = 0u;
    int parse_status = PERF_OK;
    int pub_status = PLX_OK;
    int wait_status = PERF_OK;
    int result = 0;
    bool failed = false;
    bool all_ended = true;
    double actual_pps = 0.0;
    double throughput_mbps = 0.0;
    double total_target_pps = 0.0;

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
    (void)memset(payload, 0xA5, sizeof(payload)); /* 报文头之后填充固定模式 */
    (void)memset(&header, 0, sizeof(header)); /* 返回值仅为目标指针，无需检查 */
    header.magic = PERF_MAGIC;
    header.version = PERF_VERSION;
    header.flags = PERF_FLAG_DATA;
    header.payload_size = args.payload_size;
    header.reserved = 0u;

    /* 未显式给出 --spin-us 时按本机实测唤醒过冲标定，避免固定常量在虚拟化
     * 宿主机上偏小而失效。 */
    if (args.spin_us_given == false) {
        args.spin_us = perf_spin_calibrate(PERF_SPIN_CALIB_SAMPLES);
    }

    /* 每上下文最多一个订阅，因此多 topic 各开一个上下文。 */
    for (index = 0u; index < args.topic_count; index++) {
        topics[index].name = args.topics[index];
        topics[index].plx = plx_open(NULL);
        if (topics[index].plx == NULL) {
            (void)fprintf(stderr, "perfTX: plx_open failed for topic %s\n",
                          topics[index].name);
            /* 错误输出失败不改变退出状态 */
            failed = true;
            goto cleanup;
        }
        opened++;
    }

    start_ns = perf_clock_now_ns();
    if (start_ns == 0ull) {
        (void)fprintf(stderr, "perfTX: clock_gettime failed\n");
        /* 错误输出失败不改变退出状态 */
        failed = true;
        goto cleanup;
    }
    end_ns = start_ns + ((uint64_t)args.duration_s * 1000000000ull);
    interval_ns = 1000000000ull / (uint64_t)args.rate_pps;
    spin_ns = (uint64_t)args.spin_us * 1000ull;

    for (index = 0u; index < args.topic_count; index++) {
        topics[index].next_target_ns = start_ns;
        topics[index].seq = 1u;
    }

    /* 按绝对目标时刻调度，落后时不补发，以便观察实际可达速率。 */
    while (failed == false) {
        picked = perf_tx_pick(topics, args.topic_count, end_ns);
        if (picked >= args.topic_count) {
            break;
        }

        wait_status = perf_wait_until_ns(topics[picked].next_target_ns, spin_ns);
        if (wait_status != PERF_OK) {
            failed = true;
            break;
        }
        now_ns = perf_clock_now_ns();
        if (now_ns == 0ull) {
            failed = true;
            break;
        }

        header.seq = topics[picked].seq;
        header.tx_ns = now_ns;
        (void)memcpy(payload, &header, sizeof(header)); /* 目标缓冲区非空且足够 */
        /* 接收队列满时按背压让出 CPU 并重试；perf 场景每个 topic 仅一个
         * 订阅者，重试不会产生重复投递。最多等待 1 s，避免接收端停止时永久卡住。 */
        again_deadline_ns = now_ns + 1000000000ull;
        for (;;) {
            pub_status = plx_pub(topics[picked].plx, topics[picked].name,
                                 payload, args.payload_size);
            if (pub_status != PLX_ERR_AGAIN) {
                break;
            }
            now_ns = perf_clock_now_ns();
            if (now_ns == 0ull || now_ns >= again_deadline_ns) {
                break;
            }
            (void)sched_yield();
        }
        if (pub_status != PLX_OK) {
            topics[picked].pub_errors++;
            /* 背压不是致命错误：记录后跳过本次发送，继续按目标节奏推进。 */
            if (pub_status != PLX_ERR_AGAIN) {
                (void)fprintf(stderr, "perfTX: plx_pub failed on %s: %d\n",
                              topics[picked].name, pub_status);
                failed = true;
                break;
            }
        } else {
            topics[picked].packets++;
            topics[picked].bytes += (uint64_t)args.payload_size;
        }
        topics[picked].seq++;
        topics[picked].next_target_ns =
            start_ns + ((topics[picked].seq - 1u) * interval_ns);
    }

    /* 等待发送窗口结束，使 actual_pps 的分母完整覆盖 --duration。 */
    if (failed == false) {
        wait_status = perf_sleep_until_ns(end_ns);
        if (wait_status != PERF_OK) {
            failed = true;
        }
    }

    /* 结束帧让 RX 精确退出，不依赖固定超时猜测。 */
    header.flags = PERF_FLAG_END;
    header.payload_size = PERF_HEADER_SIZE;
    header.seq = 0u;
    for (index = 0u; index < opened; index++) {
        header.tx_ns = perf_clock_now_ns();
        (void)memcpy(payload, &header, sizeof(header)); /* 目标缓冲区非空且足够 */
        for (end_retry = 0u; end_retry < 1000u; end_retry++) {
            pub_status = plx_pub(topics[index].plx, topics[index].name,
                                 payload, PERF_HEADER_SIZE);
            if (pub_status == PLX_OK || pub_status != PLX_ERR_AGAIN) {
                break;
            }
            /* 结束帧必须送达；队列满时按 1 ms 节奏重试，最多约 1 s。 */
            retry_deadline_ns = perf_clock_now_ns();
            if (retry_deadline_ns == 0ull) {
                break;
            }
            wait_status = perf_sleep_until_ns(retry_deadline_ns + 1000000ull);
            if (wait_status != PERF_OK) {
                break;
            }
        }
        if (pub_status != PLX_OK) {
            (void)fprintf(stderr, "perfTX: end frame failed on %s: %d\n",
                          topics[index].name, pub_status);
            /* 错误输出失败不改变退出状态 */
            topics[index].pub_errors++;
            failed = true;
            continue;
        }
        topics[index].end_sent = true;
    }

    end_ns = perf_clock_now_ns();
    if (end_ns == 0ull) {
        failed = true;
    }
    for (index = 0u; index < opened; index++) {
        sent_packets += topics[index].packets;
        sent_bytes += topics[index].bytes;
        pub_errors += topics[index].pub_errors;
        if (topics[index].end_sent == false) {
            all_ended = false;
        } else {
            end_sent_count++;
        }
    }
    if (end_ns > start_ns) {
        elapsed_ns = end_ns - start_ns;
        actual_pps = (double)sent_packets /
                     ((double)elapsed_ns / 1000000000.0);
        throughput_mbps = ((double)sent_bytes * 8.0 * 1000.0) /
                          (double)elapsed_ns;
    }
    total_target_pps = (double)args.rate_pps * (double)args.topic_count;

    /* 每个 topic 一行明细，便于多 topic 场景逐项对比。 */
    for (index = 0u; index < opened; index++) {
        (void)printf("perf_tx_topic topic=%s packets=%" PRIu64
                     " bytes=%" PRIu64 " pub_errors=%" PRIu64
                     " end_sent=%d target_rate_pps=%u\n",
                     topics[index].name, topics[index].packets,
                     topics[index].bytes, topics[index].pub_errors,
                     topics[index].end_sent ? 1 : 0,
                     (unsigned int)args.rate_pps);
        /* 输出失败不影响已经完成的发送结果 */
    }
    (void)printf("perf_tx packets=%" PRIu64 " bytes=%" PRIu64
                 " elapsed_ns=%" PRIu64 " actual_pps=%.3f"
                 " throughput_mbps=%.3f pub_errors=%" PRIu64
                 " end_sent=%d target_rate_pps=%u payload_size=%u"
                 " duration_s=%u topics=%u target_total_pps=%.3f"
                 " end_topics=%" PRIu64 " spin_us=%u\n",
                 sent_packets, sent_bytes, elapsed_ns, actual_pps,
                 throughput_mbps, pub_errors, all_ended ? 1 : 0,
                 (unsigned int)args.rate_pps,
                 (unsigned int)args.payload_size,
                 (unsigned int)args.duration_s,
                 (unsigned int)args.topic_count, total_target_pps,
                 end_sent_count, (unsigned int)args.spin_us);
    /* 输出失败不影响已经完成的发送结果 */

cleanup:
    for (index = 0u; index < opened; index++) {
        if (topics[index].plx != NULL) {
            (void)plx_close(topics[index].plx); /* 关闭失败无法恢复，忽略返回值 */
            topics[index].plx = NULL;
        }
    }

out:
    if (failed == true) {
        result = 1;
    }

    return result;
}
