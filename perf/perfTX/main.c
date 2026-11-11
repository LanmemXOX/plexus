/*
 * 创建日期: 2026-11-10
 * 功能: perfTX 按目标包速和包长发送带单调时间戳的测试报文。
 * 历史:
 *   2026-11-10 新增延迟与吞吐对比 perf demo 的发送端。
 */

#include "perf_common.h"

#include <inttypes.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>

/*
 * 功能：perfTX 入口，按目标速率发送数据帧，最后发送结束帧。
 * 入参 argc：命令行参数个数；argv：命令行参数数组。
 * 返回值：0 表示发送路径完成；1 表示参数、上下文或发送失败。
 * 备注：--size 是包含 32 字节报文头的 payload 总长度。
 */
int main(int argc, char **argv)
{
    perf_args_t args;
    plx_ctx_t *plx = NULL;
    uint8_t payload[PLX_MAX_PAYLOAD];
    perf_header_t header;
    uint64_t start_ns = 0;
    uint64_t end_ns = 0;
    uint64_t interval_ns = 0;
    uint64_t target_ns = 0;
    uint64_t now_ns = 0;
    uint64_t elapsed_ns = 0;
    uint64_t sent_packets = 0;
    uint64_t sent_bytes = 0;
    uint64_t pub_errors = 0;
    uint64_t seq = 0;
    int parse_status = PERF_OK;
    int pub_status = PLX_OK;
    int sleep_status = PERF_OK;
    int result = 0;
    bool failed = false;
    bool end_sent = false;
    double actual_pps = 0.0;
    double throughput_mbps = 0.0;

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

    plx = plx_open(NULL);
    if (plx == NULL) {
        (void)fprintf(stderr, "perfTX: plx_open failed\n");
        /* 错误输出失败不改变退出状态 */
        result = 1;
        goto out;
    }

    /* 报文头之后填充固定模式，接收端只校验头部和长度。 */
    (void)memset(payload, 0xA5, sizeof(payload)); /* 返回值仅为目标指针，无需检查 */
    (void)memset(&header, 0, sizeof(header)); /* 返回值仅为目标指针，无需检查 */
    header.magic = PERF_MAGIC;
    header.version = PERF_VERSION;
    header.flags = PERF_FLAG_DATA;
    header.payload_size = args.payload_size;
    header.reserved = 0u;

    start_ns = perf_clock_now_ns();
    if (start_ns == 0ull) {
        (void)fprintf(stderr, "perfTX: clock_gettime failed\n");
        /* 错误输出失败不改变退出状态 */
        result = 1;
        goto out;
    }
    end_ns = start_ns + ((uint64_t)args.duration_s * 1000000000ull);
    interval_ns = 1000000000ull / (uint64_t)args.rate_pps;

    /* 按绝对目标时刻调度，落后时不补发，以便观察实际可达速率。 */
    seq = 1u;
    while (true) {
        now_ns = perf_clock_now_ns();
        if (now_ns == 0ull) {
            failed = true;
            break;
        }
        if (now_ns >= end_ns) {
            break;
        }

        target_ns = start_ns + ((seq - 1u) * interval_ns);
        if (target_ns >= end_ns) {
            break;
        }
        if (target_ns > now_ns) {
            sleep_status = perf_sleep_until_ns(target_ns);
            if (sleep_status != PERF_OK) {
                failed = true;
                break;
            }
        }

        now_ns = perf_clock_now_ns();
        if (now_ns == 0ull) {
            failed = true;
            break;
        }
        header.seq = seq;
        header.tx_ns = now_ns;
        (void)memcpy(payload, &header, sizeof(header)); /* 目标缓冲区非空且足够 */
        pub_status = plx_pub(plx, args.topic, payload, args.payload_size);
        if (pub_status != PLX_OK) {
            (void)fprintf(stderr, "perfTX: plx_pub failed: %d\n", pub_status);
            /* 错误输出失败不改变退出状态 */
            pub_errors++;
            failed = true;
            break;
        }

        sent_packets++;
        sent_bytes += (uint64_t)args.payload_size;
        seq++;
    }

    /* 等待发送窗口结束，使 actual_pps 的分母完整覆盖 --duration。 */
    if (failed == false) {
        sleep_status = perf_sleep_until_ns(end_ns);
        if (sleep_status != PERF_OK) {
            failed = true;
        }
    }

    /* 结束帧让 RX 精确退出，不依赖固定超时猜测。 */
    header.flags = PERF_FLAG_END;
    header.payload_size = PERF_HEADER_SIZE;
    header.seq = 0u;
    header.tx_ns = perf_clock_now_ns();
    (void)memcpy(payload, &header, sizeof(header)); /* 目标缓冲区非空且足够 */
    pub_status = plx_pub(plx, args.topic, payload, PERF_HEADER_SIZE);
    if (pub_status != PLX_OK) {
        (void)fprintf(stderr, "perfTX: end frame failed: %d\n", pub_status);
        /* 错误输出失败不改变退出状态 */
        pub_errors++;
        failed = true;
    } else {
        end_sent = true;
    }

    end_ns = perf_clock_now_ns();
    if (end_ns == 0ull) {
        failed = true;
    }
    if (end_ns > start_ns) {
        elapsed_ns = end_ns - start_ns;
        actual_pps = (double)sent_packets /
                     ((double)elapsed_ns / 1000000000.0);
        throughput_mbps = ((double)sent_bytes * 8.0 * 1000.0) /
                          (double)elapsed_ns;
    }

    (void)printf("perf_tx packets=%" PRIu64 " bytes=%" PRIu64
                 " elapsed_ns=%" PRIu64 " actual_pps=%.3f"
                 " throughput_mbps=%.3f pub_errors=%" PRIu64
                 " end_sent=%d target_rate_pps=%u payload_size=%u"
                 " duration_s=%u\n",
                 sent_packets, sent_bytes, elapsed_ns, actual_pps,
                 throughput_mbps, pub_errors, end_sent ? 1 : 0,
                 (unsigned int)args.rate_pps,
                 (unsigned int)args.payload_size,
                 (unsigned int)args.duration_s);
    /* 输出失败不影响已经完成的发送结果 */

out:
    if (plx != NULL) {
        (void)plx_close(plx); /* 关闭失败无法恢复，忽略返回值 */
        plx = NULL;
    }
    if (failed == true) {
        result = 1;
    }

    return result;
}
