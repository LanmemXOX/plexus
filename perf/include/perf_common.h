/*
 * 创建日期: 2026-11-10
 * 功能: perfTX 与 perfRX 共用的参数、报文头和计时接口声明。
 * 历史:
 *   2026-11-10 新增延迟与吞吐对比 perf demo 的公共定义。
 *   2026-11-11 新增多 topic 列表解析与混合等待（休眠+自旋）接口。
 *   2026-11-16 新增 --topic-size；单进程 topic 上限从 256 放宽到 1024，
 *              以验证 shared memory 后端的大规模 topic 场景。
 *   2026-11-24 最小 topic 区域改为按 shm_protocol.h 布局推导，并新增
 *              --print-topic-size-min 供脚本查询。
 *   2026-11-25 测量稳定性改造：新增预热帧标志、--warmup-ms、--repeat、
 *              --csv 与 --rx-idle-mode，并新增进程 CPU 时间读取接口。
 *   2026-11-25 拓扑能力扩展：协议升级到 v2，报文头 reserved 字段用作
 *              writer_id；新增 --writers/--writer-id/--subscriber-id/--cpu
 *              与 CPU 绑定接口。
 */

#ifndef PERF_COMMON_H_
#define PERF_COMMON_H_

#include "lib/shm_protocol.h"

#include <plexus/plexus.h>

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#define PERF_TOPIC_DEFAULT "perf.demo"
#define PERF_RATE_DEFAULT 1000u
#define PERF_PAYLOAD_SIZE_DEFAULT 256u
#define PERF_DURATION_DEFAULT 5u
#define PERF_TIMEOUT_DEFAULT_MS 10000u
/* 速率上限：>=1Gpps 时目标间隔按 1ns 推进，实际由发送路径限速。 */
#define PERF_RATE_MAX 4000000000u
#define PERF_DURATION_MAX 3600u
#define PERF_TIMEOUT_MAX_MS 3600000u
/* 每个 topic 在共享内存后端申请的固定区域大小。 */
#define PERF_TOPIC_SIZE_DEFAULT 65536u
/* 最小区域由 shm_protocol.h 的布局推导：ring 头加最少槽位。
 * 协议布局改动后该下限自动跟随，不再依赖手写常量。 */
#define PERF_TOPIC_SIZE_MIN \
    ((uint32_t)(sizeof(plx_shm_ring_t) + \
                ((size_t)PLX_SHM_MIN_SLOTS * sizeof(plx_shm_slot_t))))
#define PERF_TOPIC_SIZE_MAX 1073741824u

_Static_assert(PERF_TOPIC_SIZE_MIN <= PERF_TOPIC_SIZE_MAX,
               "topic size minimum must not exceed the maximum");
_Static_assert(PERF_TOPIC_SIZE_DEFAULT >= PERF_TOPIC_SIZE_MIN,
               "default topic size must cover the layout minimum");

/*
 * 功能：把请求的 topic 区域大小按页取整后，算出实际可用槽数。
 * 入参 request_size：请求的区域字节数（未经页对齐）。
 * 入参 page_size：daemon 的页大小，须为正。
 * 返回值：槽数；请求小于布局下限时返回 0。
 * 备注：与 daemon 的 plxd_region_layout 同构：区域按页向上取整，
 *       容量 = (region_size - sizeof(plx_shm_ring_t)) / sizeof(plx_shm_slot_t)。
 *       该函数让 perf 与脚本能在启动前就把“实际槽数”记进 CSV 与报告。
 */
static inline uint32_t perf_topic_slot_count(uint32_t request_size,
                                             uint32_t page_size)
{
    size_t minimum = sizeof(plx_shm_ring_t) +
                     ((size_t)PLX_SHM_MIN_SLOTS * sizeof(plx_shm_slot_t));
    size_t rounded = (size_t)request_size;
    size_t remainder = 0u;
    size_t capacity = 0u;

    if ((request_size < minimum) || (page_size == 0u)) {
        return 0u;
    }
    remainder = rounded % (size_t)page_size;
    if (remainder != 0u) {
        rounded += (size_t)page_size - remainder;
    }
    if (rounded <= sizeof(plx_shm_ring_t)) {
        return 0u;
    }
    capacity = (rounded - sizeof(plx_shm_ring_t)) / sizeof(plx_shm_slot_t);
    if (capacity > UINT32_MAX) {
        return 0u;
    }
    return (uint32_t)capacity;
}

/* 单个进程最多同时承载的 topic 数：每个 topic 独占一个 plx 上下文。 */
#define PERF_TOPICS_MAX 1024u
/* 逗号列表的私有存储容量：预留分隔符与结尾零字节。 */
#define PERF_TOPIC_LIST_MAX ((PERF_TOPICS_MAX * (PLX_MAX_TOPIC + 1u)) + 1u)
/* 混合等待的默认自旋窗口：仅作为自动标定失败时的兜底值。 */
#define PERF_SPIN_DEFAULT_US 200u
#define PERF_SPIN_MIN_US 50u
#define PERF_SPIN_MAX_US 5000u
/* 自旋窗口自动标定的采样参数：每次睡 1 ms，取过冲分位数再留余量。 */
#define PERF_SPIN_CALIB_SAMPLES 200u
#define PERF_SPIN_CALIB_SLEEP_NS 1000000ull

/* 报文头固定 32 字节：magic/version/flags/payload_size/reserved/seq/tx_ns。 */
#define PERF_HEADER_SIZE 32u
#define PERF_MAGIC 0x50455246u
#define PERF_VERSION 2u
/* v2 起 reserved 字段改作 writer_id，用于多发布者拓扑。
 * 这是 perf 内部协议版本，与 plexus 库的 ABI 无关。 */
/* flags 取值：普通数据帧、结束帧、预热帧（接收端不计入统计）。 */
#define PERF_FLAG_DATA 0u
#define PERF_FLAG_END 1u
#define PERF_FLAG_WARMUP 2u
/* 预热默认时长与上限：正式计时前先跑一段让路径进入稳态。 */
#define PERF_WARMUP_DEFAULT_MS 200u
#define PERF_WARMUP_MAX_MS 60000u

/* 拓扑上限：单个 perfTX 承载的发布者标识最多 16 个；订阅者上限由库的
 * PLX_SHM_MAX_SUBSCRIBERS 决定，脚本层负责校验并给出明确错误。 */
#define PERF_SUBSCRIBERS_MAX 256u
#define PERF_WRITERS_MAX PERF_SUBSCRIBERS_MAX
/* 未指定 CPU 或 CPU 集合时的哨兵值。 */
#define PERF_CPU_NONE (-1)
/* CPU 列表字符串容量：足够容纳 "0-3,8,10-15" 之类的中等规模集合。 */
#define PERF_CPUS_TEXT_MAX 256u
/* 单个进程可解析的 CPU 集合上限：非 0 起点的连续区间会被展开，留足余量。 */
#define PERF_CPUS_MAX 256u
/* 启动栅栏：一次最多集齐 512 个进程，覆盖高订阅进程数拓扑。 */
#define PERF_BARRIER_EXPECT_MAX 512u
/* 集齐后到统一窗口起点的提前量上限，单位毫秒。 */
#define PERF_BARRIER_LEAD_MAX_MS 1000u
#define PERF_BARRIER_LEAD_DEFAULT_MS 20u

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

/* 接收端空闲策略：数据流动时始终无阻塞自旋，空闲足够久后如何让出 CPU。 */
typedef enum perf_rx_idle_mode_e {
    PERF_RX_IDLE_SPIN = 0,  /* 永不阻塞：最低延迟，但 RX 常驻吃满一核 */
    PERF_RX_IDLE_BLOCK = 1  /* 连续空转达到阈值后短暂阻塞，默认 */
} perf_rx_idle_mode_t;

#define PERF_RX_IDLE_MODE_DEFAULT PERF_RX_IDLE_BLOCK

/* 发布端遇到 PLX_ERR_BUSY 的处理策略。 */
typedef enum perf_again_mode_e {
    PERF_AGAIN_STALL = 0,  /* 默认：一直等到成功，把背压等待时间计入统计 */
    PERF_AGAIN_DROP = 1    /* 仅显式指定：超时后放弃该序号，会产生真实空洞 */
} perf_again_mode_t;

#define PERF_AGAIN_MODE_DEFAULT PERF_AGAIN_STALL

typedef struct perf_args_s {
    const char *topic;                      /* 兼容单 topic 用法，等价于 topics[0] */
    const char *topics[PERF_TOPICS_MAX];    /* topic 列表，元素指向 argv 或 topic_storage */
    char topic_storage[PERF_TOPIC_LIST_MAX]; /* --topics 列表的私有副本，供就地切分 */
    uint32_t topic_count;
    uint32_t rate_pps;
    uint32_t payload_size;
    uint32_t topic_size;
    uint32_t duration_s;
    uint32_t timeout_ms;
    uint32_t spin_us;
    uint32_t warmup_ms;                     /* 正式计时前的预热时长，0 表示关闭 */
    perf_rx_idle_mode_t rx_idle_mode;       /* RX 空闲后的让出 CPU 策略 */
    perf_again_mode_t again_mode;           /* TX 遇到 PLX_ERR_BUSY 的策略 */
    bool spin_us_given;                     /* 命令行显式给出 --spin-us 时为真 */
    /* 拓扑参数：由 run_topology.sh 拆分到每个进程；单进程直接运行时也可手填。 */
    uint32_t writers;                       /* 发布者进程总数，至少 1 */
    uint32_t subscribers;                   /* 同一 topic 的订阅者进程总数，至少 1 */
    uint32_t writer_id;                     /* 本进程的发布者标识，写入报文头 reserved */
    uint32_t subscriber_id;                 /* 本进程的订阅者标识，仅用于输出与 CSV */
    int cpu_list[PERF_CPUS_MAX];            /* --cpus 解析出的可用 CPU 集合 */
    uint32_t cpu_count;
    int pin_cpu;                            /* --cpu 指定的绑定核；PERF_CPU_NONE 表示不绑定 */
    bool pin_none;                          /* --pin none 时为真，表示不自动绑定 */
    const char *barrier_path;               /* 启动栅栏文件；为空表示不做栅栏同步 */
    const char *barrier_tag;                /* 本进程写入栅栏的唯一标签 */
    uint32_t barrier_expect;                /* 栅栏需要集齐的进程数；0 表示 writers+subscribers */
    uint32_t barrier_lead_ms;               /* 集齐后到统一窗口起点的提前量 */
    bool help;
} perf_args_t;

#define PERF_OK 0
#define PERF_HELP 1
#define PERF_ERR (-1)
/* 仅供脚本查询 shared memory 的 topic 区域下限，查询后立即退出。 */
#define PERF_PRINT_TOPIC_SIZE_MIN 2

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
 * 返回值：PERF_OK 表示成功；PERF_HELP 表示请求帮助；
 *         PERF_PRINT_TOPIC_SIZE_MIN 表示请求打印 topic 区域下限；
 *         PERF_ERR 表示参数非法。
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

/*
 * 功能：读取本进程累计消耗的 CPU 时间。
 * 入参：无。
 * 返回值：成功返回累计 CPU 时间（单位微秒，含用户态与内核态）；读取失败
 *         返回 0。
 * 备注：基于 CLOCK_PROCESS_CPUTIME_ID；调用方在统计区间前后各读一次并相减，
 *       再除以墙钟时长即得到该区间的 CPU 占用率。
 */
uint64_t perf_process_cpu_us(void);

/*
 * 功能：解析 CPU 列表文本，如 "0"、"0,1"、"0-3"、"0-1,4,6-7"。
 * 入参 text：逗号分隔的列表，不得为空。
 * 入参 cpus：输出数组；max_cpus 为其可容纳的元素个数。
 * 入参 count：输出解析出的 CPU 个数，不得为空。
 * 返回值：PERF_OK 表示成功；PERF_ERR 表示格式非法、区间反向或超出上限。
 * 备注：区间两端含端点；重复 CPU 视为非法，避免拓扑映射出现歧义。
 */
int perf_cpus_parse(const char *text, int *cpus, uint32_t max_cpus,
                    uint32_t *count);

/*
 * 功能：把当前线程绑定到指定 CPU。
 * 入参 cpu：目标 CPU 编号；PERF_CPU_NONE 表示不做绑定。
 * 返回值：PERF_OK 表示成功或无需绑定；PERF_ERR 表示 sched_setaffinity 失败。
 * 备注：只影响调用线程；失败时打印 errno 便于定位容器 CPU 限制。
 */
int perf_cpu_bind(int cpu);

/*
 * 功能：读取当前进程允许使用的 CPU 集合。
 * 入参 cpus：输出数组；max_cpus 为其容量。
 * 入参 count：输出 CPU 个数，不得为空。
 * 返回值：PERF_OK 表示成功；PERF_ERR 表示 sched_getaffinity 失败或集合为空。
 * 备注：结果按 CPU 编号升序排列，默认 --cpus 即取该集合。
 */
int perf_cpus_current(int *cpus, uint32_t max_cpus, uint32_t *count);

/*
 * 功能：把 CPU 数组格式化为 "0,1" 形式的文本。
 * 入参 cpus：CPU 数组；count：元素个数。
 * 入参 text：输出缓冲区；text_size 为其字节数。
 * 返回值：PERF_OK 表示成功；PERF_ERR 表示缓冲区不足。
 * 备注：输出失败不改变程序退出状态，调用方按需检查。
 */
int perf_cpus_format(const int *cpus, uint32_t count, char *text,
                     size_t text_size);

/*
 * 功能：文件栅栏，用于多个 perf 进程之间同步启动窗口。
 * 入参 path：栅栏文件路径，调用方负责在每轮开始前删除旧文件。
 * 入参 tag：本进程写入的标识行，如 "rx0"、"tx1"。
 * 入参 expected：需要集齐的标识行数（订阅者数加发布者数）。
 * 入参 timeout_ms：最长等待毫秒数。
 * 入参 lead_ns：集齐后留给各进程进入测量循环的提前量，单位纳秒。
 * 入参 start_ns：输出统一窗口起点（单调时钟纳秒），不得为空。
 * 返回值：PERF_OK 表示已集齐并取得统一起点；PERF_ERR 表示超时、写入或
 *         时钟失败。
 * 备注：所有进程以 O_APPEND 追加一行后轮询行数；集齐后由第一个成功独占
 *       创建 "<path>.start" 的进程算出统一窗口起点写进去，其余进程读取
 *       同一数值，从而避免固定 sleep 与逐进程取时钟造成的启动偏斜。
 */
int perf_barrier_sync(const char *path, const char *tag, uint32_t expected,
                      uint32_t timeout_ms, uint64_t lead_ns,
                      uint64_t *start_ns);

#endif /* PERF_COMMON_H_ */
