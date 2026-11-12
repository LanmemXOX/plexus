/*
 * 创建日期: 2026-11-10
 * 功能: perfTX 与 perfRX 共用的参数、报文头和计时接口声明。
 * 历史:
 *   2026-11-10 新增延迟与吞吐对比 perf demo 的公共定义。
 *   2026-11-11 新增多 topic 列表解析与混合等待（休眠+自旋）接口。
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

/* 单个进程最多同时承载的 topic 数：每个 topic 独占一个 plx 上下文。 */
#define PERF_TOPICS_MAX 256u
/* 逗号列表的私有存储容量：预留分隔符与结尾零字节。 */
#define PERF_TOPIC_LIST_MAX ((PERF_TOPICS_MAX * (PLX_MAX_TOPIC + 1u)) + 1u)
/* 混合等待的默认自旋窗口：仅作为自动标定失败时的兜底值。 */
#define PERF_SPIN_DEFAULT_US 200u
#define PERF_SPIN_MIN_US 50u
#define PERF_SPIN_MAX_US 5000u
/* 自旋窗口自动标定的采样参数：每次睡 1 ms，取过冲分位数再留余量。 */
#define PERF_SPIN_CALIB_SAMPLES 200u
#define PERF_SPIN_CALIB_SLEEP_NS 1000000ull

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
    const char *topic;                      /* 兼容单 topic 用法，等价于 topics[0] */
    const char *topics[PERF_TOPICS_MAX];    /* topic 列表，元素指向 argv 或 topic_storage */
    char topic_storage[PERF_TOPIC_LIST_MAX]; /* --topics 列表的私有副本，供就地切分 */
    uint32_t topic_count;
    uint32_t rate_pps;
    uint32_t payload_size;
    uint32_t duration_s;
    uint32_t timeout_ms;
    uint32_t spin_us;
    bool spin_us_given;                     /* 命令行显式给出 --spin-us 时为真 */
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
 * 备注：--rate 在 RX 中只作为配置展示，不参与接收逻辑；--topic 与 --topics
 *       同时出现时以最后一个为准。
 */
int perf_args_parse(int argc, char **argv, perf_args_t *args);

/*
 * 功能：把逗号分隔的 topic 列表切分到调用方提供的私有存储。
 * 入参 text：形如 "a,b,c" 的列表，不得为空。
 * 入参 storage：存储副本的缓冲区；storage_size 为其字节数。
 * 入参 topics：输出指针数组；max_topics 为可容纳的元素个数。
 * 入参 count：输出实际 topic 个数，不得为空。
 * 返回值：PERF_OK 表示成功；PERF_ERR 表示格式非法、重复或超出上限。
 * 备注：成功时 topics 元素指向 storage 内部，调用方需保证 storage 生命周期
 *       覆盖 topics 的使用期；失败时不修改 count。
 */
int perf_topics_parse(const char *text, char *storage, size_t storage_size,
                      const char **topics, uint32_t max_topics,
                      uint32_t *count);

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
 * 备注：使用绝对时钟避免逐包累积调度误差；内核唤醒粒度会带来数十微秒滞后，
 *       对唤醒时刻敏感的场景应改用 perf_wait_until_ns。
 */
int perf_sleep_until_ns(uint64_t deadline_ns);

/*
 * 功能：自旋到指定的单调时钟绝对时刻。
 * 入参 deadline_ns：目标时刻，单位纳秒。
 * 返回值：PERF_OK 表示已到达；PERF_ERR 表示时钟读取失败。
 * 备注：纯自旋会占满一个 CPU，仅适合毫秒以下的短窗口。
 */
int perf_spin_until_ns(uint64_t deadline_ns);

/*
 * 功能：按“休眠到窗口起点再自旋”的混合策略等待到目标时刻。
 * 入参 deadline_ns：目标时刻，单位纳秒；spin_ns：末段自旋窗口长度。
 * 返回值：PERF_OK 表示已到达；PERF_ERR 表示休眠或时钟读取失败。
 * 备注：spin_ns 为 0 时退化为纯休眠；窗口大于剩余时间时立即进入自旋。
 */
int perf_wait_until_ns(uint64_t deadline_ns, uint64_t spin_ns);

/*
 * 功能：标定本机 clock_nanosleep 的唤醒过冲，给出建议的自旋窗口。
 * 入参 samples：要采集的睡眠次数；至少 16 次才具备统计意义。
 * 返回值：成功返回建议的自旋窗口（单位微秒，已钳制在 PERF_SPIN_MIN_US..
 *         PERF_SPIN_MAX_US）；时钟读取失败返回 PERF_SPIN_DEFAULT_US。
 * 备注：按 1 ms 睡眠采样并取 99 分位过冲，再上浮 25% 作为余量；过冲在虚拟化
 *       宿主机上会随宿主负载漂移，因此运行期标定比固定常量可靠。
 */
uint32_t perf_spin_calibrate(uint32_t samples);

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
