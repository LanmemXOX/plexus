/*
 * 创建日期: 2026-11-10
 * 功能: perfTX 与 perfRX 共用的参数、报文头和计时接口声明。
 * 历史:
 *   2026-11-10 新增延迟与吞吐对比 perf demo 的公共定义。
 */

#ifndef PERF_COMMON_H_
#define PERF_COMMON_H_

#include <plexus/plexus.h>

#include <stdbool.h>
#include <stdint.h>

#define PERF_TOPIC_DEFAULT "perf.demo"
#define PERF_RATE_DEFAULT 1000u
#define PERF_PAYLOAD_SIZE_DEFAULT 256u
#define PERF_DURATION_DEFAULT 5u
#define PERF_TIMEOUT_DEFAULT_MS 10000u
#define PERF_RATE_MAX 1000000u
#define PERF_DURATION_MAX 3600u
#define PERF_TIMEOUT_MAX_MS 3600000u

#define PERF_HEADER_SIZE 32u
#define PERF_MAGIC 0x50455246u
#define PERF_VERSION 1u
#define PERF_FLAG_DATA 0u
#define PERF_FLAG_END 1u

/* 报文头放在 payload 起始处；载荷长度以字节为单位，包含本头。 */
typedef struct perf_header_s {
    uint32_t magic;
    uint16_t version;
    uint16_t flags;
    uint32_t payload_size;
    uint32_t reserved;
    uint64_t seq;
    uint64_t tx_ns;
} perf_header_t;

_Static_assert(sizeof(perf_header_t) == PERF_HEADER_SIZE,
               "perf_header_t must stay 32 bytes");

typedef struct perf_args_s {
    const char *topic;
    uint32_t rate_pps;
    uint32_t payload_size;
    uint32_t duration_s;
    uint32_t timeout_ms;
    bool help;
} perf_args_t;

#define PERF_OK 0
#define PERF_HELP 1
#define PERF_ERR (-1)

/*
 * 功能：把参数结构恢复为默认值。
 * 入参 args：待初始化的参数结构；为空时直接返回。
 * 返回值：无。
 * 备注：调用方必须在解析命令行前调用一次。
 */
void perf_args_init(perf_args_t *args);

/*
 * 功能：解析 perfTX/perfRX 共用命令行参数。
 * 入参 argc：参数个数；argv：参数数组。
 * 入参 args：输出参数结构，不得为空。
 * 返回值：PERF_OK 表示成功；PERF_HELP 表示请求帮助；PERF_ERR 表示参数非法。
 * 备注：--rate 在 RX 中只作为配置展示，不参与接收逻辑。
 */
int perf_args_parse(int argc, char **argv, perf_args_t *args);

/*
 * 功能：打印命令行用法。
 * 入参 program：程序名，可为空。
 * 返回值：无。
 * 备注：输出失败不改变程序退出状态。
 */
void perf_args_print_usage(const char *program);

/*
 * 功能：读取单调时钟当前纳秒值。
 * 入参：无。
 * 返回值：成功返回纳秒值；时钟读取失败返回 0。
 * 备注：同一主机上的所有进程共享 CLOCK_MONOTONIC，可用于单机单向延迟。
 */
uint64_t perf_clock_now_ns(void);

/*
 * 功能：休眠到指定的单调时钟绝对时刻。
 * 入参 deadline_ns：目标时刻，单位纳秒。
 * 返回值：PERF_OK 表示已到达；PERF_ERR 表示休眠失败或被中断。
 * 备注：使用绝对时钟避免逐包累积调度误差。
 */
int perf_sleep_until_ns(uint64_t deadline_ns);

/*
 * 功能：把十进制字符串解析为限定范围的 uint32_t。
 * 入参 text：十进制字符串；min_value/max_value：允许范围。
 * 入参 value：解析结果输出，不得为空。
 * 返回值：PERF_OK 表示成功；PERF_ERR 表示格式或范围非法。
 * 备注：不接受负号、空串、尾随字符。
 */
int perf_parse_u32(const char *text, uint32_t min_value, uint32_t max_value,
                   uint32_t *value);

#endif /* PERF_COMMON_H_ */
