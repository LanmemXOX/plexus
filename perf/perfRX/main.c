/*
 * 创建日期: 2026-11-10
 * 功能: perfRX 接收测试报文并统计单向延迟分布与接收吞吐。
 * 历史:
 *   2026-11-10 新增延迟与吞吐对比 perf demo 的接收端。
 *   2026-11-11 支持单进程多 topic：每个 topic 独占一个 plx 上下文并各自
 *              维护延迟直方图，输出逐 topic 明细与汇总统计。
 *   2026-11-16 支持 plx_topic_init；单进程 topic 数 >64 时改用进程级共享
 *              延迟直方图，避免大规模 topic 的常驻内存超限。
 *   2026-11-24 新增 --print-topic-size-min，输出由协议布局推导的最小区域。
 *   2026-11-25 测量稳定性改造：结束时刻只取一次供所有 topic 共用；预热帧不计
 *              入统计；单进程 topic 超过 16 个时共享直方图并在计时前预触达；
 *              新增 --rx-idle-mode（默认 block）；补充 CPU 时间输出。
 *   2026-11-25 拓扑扩展：按 writer_id 分桶维护序列，收齐 writers 个结束帧才退出；
 *              新增 --cpu 绑定、启动栅栏与 topic_slots 输出。
 */

#include "perf_common.h"

#include <inttypes.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define PERF_POLL_SLICE_MS 100
#define PERF_IDLE_BLOCK_MS 1
#define PERF_SPIN_PASSES 2000u
#define PERF_LATENCY_BUCKETS 100001u
/* 单进程 topic 数超过该值时，所有 topic 共享一个进程级延迟直方图，限制常驻内存。 */
#define PERF_TOPIC_HISTOGRAM_MAX 16u
/* plx_subscribe 成功时返回订阅 ID，当前实现恒为 1；退订时使用同一 ID。 */
#define PERF_SUBSCRIBE_OK 1
#define PERF_SUBSCRIPTION_ID 1

/* 单个 topic 的接收状态：上下文、延迟直方图与序列统计。 */
typedef struct perf_rx_topic_s {
    plx_ctx_t *plx;
    const char *name;
    uint64_t *latency_buckets;
    bool shared_histogram;
    uint64_t packets;
    uint64_t bytes;
    uint64_t first_packet_ns;
    uint64_t latency_samples;
    uint64_t total_latency_ns;
    uint64_t min_latency_ns;
    uint64_t max_latency_ns;
    uint64_t seq_gaps;
    uint64_t out_of_order;
    /* AF_UNIX SOCK_DGRAM 单写者对单端点严格保序，同一 writer 的 seq 回退只可能
     * 是重复投递（epoll 多端点部分成功后调用方整帧重试）。duplicates 与
     * out_of_order 同步累加，前者用于报告口径，后者保留给旧脚本读取。 */
    uint64_t duplicates;
    uint64_t malformed;
    uint64_t time_errors;
    uint64_t over_limit;
    /* v2 协议按 writer_id 分别跟踪序列，避免多个发布者交错时误报 gap。 */
    uint64_t last_seq[PERF_WRITERS_MAX];
    bool have_last_seq[PERF_WRITERS_MAX];
    bool writer_done[PERF_WRITERS_MAX];
    uint32_t writers;          /* 该 topic 期望的发布者数量 */
    uint32_t done_writers;     /* 已收到结束帧的发布者数量 */
    uint64_t end_frames;       /* 收到的结束帧总数，用于输出核对 */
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
    uint32_t writer = 0u;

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
    /* v2 协议：reserved 是发布者标识；越界说明发送端或拓扑配置有误。 */
    writer = header.reserved;
    if ((writer >= PERF_WRITERS_MAX) || (writer >= state->writers)) {
        state->malformed++;
        state->valid = false;
        goto out;
    }

    if (header.flags == PERF_FLAG_WARMUP) {
        /* 预热帧只用于把路径带入稳态，不计入任何统计。 */
        goto out;
    }
    if (header.flags == PERF_FLAG_END) {
        if (header.payload_size != PERF_HEADER_SIZE) {
            state->malformed++;
            state->valid = false;
            goto out;
        }
        state->end_frames++;
        if (state->writer_done[writer] == false) {
            state->writer_done[writer] = true;
            state->done_writers++;
        }
        if (state->done_writers >= state->writers) {
            state->done = true;
        }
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
    if (state->have_last_seq[writer] == true) {
        if (header.seq <= state->last_seq[writer]) {
            /* 单写者对单端点保序，seq 不前进只能是重复投递。 */
            state->out_of_order++;
            state->duplicates++;
            if (header.seq < state->last_seq[writer]) {
                state->last_seq[writer] = header.seq;
            }
        } else if (header.seq > (state->last_seq[writer] + 1u)) {
            state->seq_gaps += header.seq - state->last_seq[writer] - 1u;
        }
    }
    state->last_seq[writer] = header.seq;
    state->have_last_seq[writer] = true;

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
 * 功能：在计时窗口开始前把延迟直方图的物理页全部触达。
 * 入参 buckets：直方图基址；buckets_count：桶数量。
 * 返回值：无。
 * 备注：calloc 只提供零页映射，首次写入才会产生缺页中断。若不预热，计时
 *       窗口内的缺页会把开销计进延迟分布；逐页写入零值可提前完成映射。
 */
static void perf_rx_touch_histogram(uint64_t *buckets, uint32_t buckets_count)
{
    size_t page_size = 4096u;
    size_t bytes = 0u;
    size_t offset = 0u;

    if ((buckets == NULL) || (buckets_count == 0u)) {
        goto out;
    }
    bytes = (size_t)buckets_count * sizeof(uint64_t);
    for (offset = 0u; offset < bytes; offset += page_size) {
        /* 写入零值不改变已有计数；返回值仅为目标指针，无需检查 */
        ((volatile unsigned char *)buckets)[offset] = 0u;
    }

out:
    return;
}

/*
 * 功能：打印单个 topic 的接收统计行。
 * 入参 state：topic 接收状态，不得为空。
 * 入参 end_ns：所有 topic 共用的结束时刻，避免逐个取时钟把前序 topic 的
 *             百分位扫描耗时计入后续 topic 的 elapsed。
 * 返回值：无。
 * 备注：字段名与单 topic 版本的 perf_rx 行保持一致，便于脚本复用。
 */
static void perf_rx_print_topic(const perf_rx_topic_t *state, uint64_t end_ns)
{
    uint64_t elapsed_ns = 0ull;
    double actual_pps = 0.0;
    double throughput_mbps = 0.0;
    double avg_latency_us = 0.0;
    uint64_t p50_ns = 0ull;
    uint64_t p95_ns = 0ull;
    uint64_t p99_ns = 0ull;

    if (state == NULL) {
        goto out;
    }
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
    if (state->shared_histogram == false) {
        p50_ns = perf_percentile_ns(state->latency_buckets,
                                    state->latency_samples, 50u);
        p95_ns = perf_percentile_ns(state->latency_buckets,
                                    state->latency_samples, 95u);
        p99_ns = perf_percentile_ns(state->latency_buckets,
                                    state->latency_samples, 99u);
    }

    (void)printf("perf_rx_topic topic=%s packets=%" PRIu64 " bytes=%" PRIu64
                 " actual_pps=%.3f throughput_mbps=%.3f"
                 " min_latency_us=%.3f avg_latency_us=%.3f"
                 " p50_latency_us=%.3f p95_latency_us=%.3f"
                 " p99_latency_us=%.3f max_latency_us=%.3f"
                 " seq_gaps=%" PRIu64 " out_of_order=%" PRIu64
                 " duplicates=%" PRIu64
                 " malformed=%" PRIu64 " time_errors=%" PRIu64
                 " over_limit=%" PRIu64 " end_frames=%" PRIu64
                 " writers=%u done_writers=%u done=%d valid=%d\n",
                 state->name, state->packets, state->bytes, actual_pps,
                 throughput_mbps,
                 (state->latency_samples > 0u) ?
                     ((double)state->min_latency_ns / 1000.0) : 0.0,
                 avg_latency_us,
                 (double)p50_ns / 1000.0,
                 (double)p95_ns / 1000.0,
                 (double)p99_ns / 1000.0,
                 (double)state->max_latency_ns / 1000.0,
                 state->seq_gaps, state->out_of_order, state->duplicates,
                 state->malformed,
                 state->time_errors, state->over_limit, state->end_frames,
                 (unsigned int)state->writers,
                 (unsigned int)state->done_writers,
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
    uint64_t total_duplicates = 0u;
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
    uint64_t cpu_start_us = 0ull;
    uint64_t cpu_end_us = 0ull;
    uint64_t barrier_ns = 0ull;
    uint64_t page_size = 0ull;
    uint32_t topic_slots = 0u;
    double cpu_pct = 0.0;
    int parse_status = PERF_OK;
    int subscribe_status = PLX_OK;
    int init_status = PLX_OK;
    int poll_status = PLX_OK;
    int unsubscribe_status = PLX_OK;
    int bind_status = PERF_OK;
    int barrier_status = PERF_OK;
    int result = 0;
    bool failed = false;
    bool all_valid = true;
    bool shared_histograms = false;
    double actual_pps = 0.0;
    double throughput_mbps = 0.0;
    double avg_latency_us = 0.0;

    perf_args_init(&args);
    parse_status = perf_args_parse(argc, argv, &args);
    if (parse_status == PERF_HELP) {
        perf_args_print_usage(argv[0]);
        goto out;
    }
    if (parse_status == PERF_PRINT_TOPIC_SIZE_MIN) {
        (void)printf("%u\n", (unsigned int)PERF_TOPIC_SIZE_MIN);
        /* 标准输出失败不改变退出状态 */
        goto out;
    }
    if (parse_status != PERF_OK) {
        perf_args_print_usage(argv[0]);
        result = 1;
        goto out;
    }

    shared_histograms = (args.topic_count > PERF_TOPIC_HISTOGRAM_MAX);
    /* 记录实际区域大小推导出的槽数，便于 CSV 与报告区分名义 topic-size 与
     * 真实环形深度；共享内存后端按页向上取整，12512 名义值只有 2 槽。 */
    page_size = (uint64_t)sysconf(_SC_PAGESIZE);
    topic_slots = perf_topic_slot_count(args.topic_size, (uint32_t)page_size);
    /* 拓扑脚本按轮转给出 --cpu；未指定时保持进程原有亲和性。 */
    if (args.pin_cpu != PERF_CPU_NONE) {
        bind_status = perf_cpu_bind(args.pin_cpu);
        if (bind_status != PERF_OK) {
            result = 1;
            goto out;
        }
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
        /* 每个 topic 都期望收到 writers 个发布者的结束帧。 */
        topics[index].writers = args.writers;
        /* 先把本槽纳入清理范围：plx_open 失败时该槽的 plx 仍为 NULL，清理
         * 循环会跳过它；成功时则保证后续任一步失败都不会漏掉这个上下文。 */
        prepared = index + 1u;
        topics[index].plx = plx_open(NULL);
        if (topics[index].plx == NULL) {
            (void)fprintf(stderr, "perfRX: plx_open failed for topic %s\n",
                          topics[index].name);
            /* 错误输出失败不改变退出状态 */
            failed = true;
            goto subscribe_fail;
        }
        init_status = plx_topic_init(topics[index].plx, topics[index].name,
                                     (size_t)args.topic_size);
        if (init_status != PLX_OK) {
            (void)fprintf(stderr,
                          "perfRX: plx_topic_init failed for %s: %d\n",
                          topics[index].name, init_status);
            /* 错误输出失败不改变退出状态 */
            failed = true;
            goto subscribe_fail;
        }
        if (shared_histograms == true) {
            topics[index].latency_buckets = aggregate;
            topics[index].shared_histogram = true;
        } else {
            buckets = (uint64_t *)calloc((size_t)PERF_LATENCY_BUCKETS,
                                         sizeof(uint64_t));
            if (buckets == NULL) {
                (void)fprintf(stderr,
                              "perfRX: calloc latency histogram failed\n");
                /* 错误输出失败不改变退出状态 */
                failed = true;
                goto subscribe_fail;
            }
            topics[index].latency_buckets = buckets;
            topics[index].shared_histogram = false;
            buckets = NULL;
        }

        subscribe_status = plx_subscribe(topics[index].plx,
                                         topics[index].name,
                                         perf_rx_callback, &topics[index]);
        if (subscribe_status != PERF_SUBSCRIBE_OK) {
            (void)fprintf(stderr, "perfRX: plx_subscribe failed for %s: %d\n",
                          topics[index].name, subscribe_status);
            /* 错误输出失败不改变退出状态 */
            failed = true;
            goto subscribe_fail;
        }
        topics[index].subscribed = true;
    }

    /* 计时窗口开始前主动触达直方图所有页，避免测量期间的缺页开销。 */
    for (index = 0u; index < args.topic_count; index++) {
        if (topics[index].shared_histogram == false) {
            perf_rx_touch_histogram(topics[index].latency_buckets,
                                    PERF_LATENCY_BUCKETS);
        }
    }
    if (shared_histograms == true) {
        perf_rx_touch_histogram(aggregate, PERF_LATENCY_BUCKETS);
    }

    /* 先打印就绪行，让脚本确认本订阅者已完成注册（订阅在共享内存里已生效），
     * 再做启动栅栏。顺序不能反：若先栅栏后注册，早到的写者会在
     * active_subscribers 仍为 0 时被静默丢弃。 */
    (void)printf("PERF_RX_READY topic=%s topics=%u timeout_ms=%u rate_pps=%u"
                 " payload_size=%u topic_size=%u topic_slots=%u writers=%u"
                 " subscriber_id=%u pin_cpu=%d\n",
                 topics[0].name, (unsigned int)args.topic_count,
                 (unsigned int)args.timeout_ms, (unsigned int)args.rate_pps,
                 (unsigned int)args.payload_size,
                 (unsigned int)args.topic_size, (unsigned int)topic_slots,
                 (unsigned int)args.writers,
                 (unsigned int)args.subscriber_id, args.pin_cpu);
    /* 输出失败不改变接收流程 */
    (void)fflush(stdout); /* 输出失败不影响接收流程 */

    /* 启动栅栏：全部写者与订阅者登记完毕后，由一个领先者写入统一时间戳，
     * 所有进程据此对齐计时窗口起点，避免用固定 sleep 猜测。 */
    if (args.barrier_path != NULL) {
        barrier_status = perf_barrier_sync(args.barrier_path, args.barrier_tag,
                                           args.barrier_expect,
                                           args.timeout_ms,
                                           (uint64_t)args.barrier_lead_ms *
                                               1000000ull,
                                           &barrier_ns);
        if (barrier_status != PERF_OK) {
            failed = true;
            goto clock_fail;
        }
        start_ns = barrier_ns;
    } else {
        start_ns = perf_clock_now_ns();
        if (start_ns == 0ull) {
            (void)fprintf(stderr, "perfRX: clock_gettime failed\n");
            /* 错误输出失败不改变退出状态 */
            failed = true;
            goto clock_fail;
        }
    }
    cpu_start_us = perf_process_cpu_us();
    deadline_ns = start_ns + ((uint64_t)args.timeout_ms * 1000000ull);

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
         * 多等一个阻塞窗口，因此默认在单上下文场景启用阻塞；--rx-idle-mode
         * spin 关闭阻塞以拿到最低延迟，代价是 RX 常驻吃满一核。多上下文在
         * block 模式下也按同一规则阻塞：先把每个上下文都非阻塞取一遍，再在
         * 一个上下文上短阻塞，避免长时间无人消费导致的空转。 */
        if ((args.rx_idle_mode == PERF_RX_IDLE_SPIN) ||
            (args.topic_count == 0u)) {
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

    for (index = 0u; index < args.topic_count; index++) {
        perf_rx_print_topic(&topics[index], end_ns);
        total_packets += topics[index].packets;
        total_bytes += topics[index].bytes;
        total_samples += topics[index].latency_samples;
        total_latency_ns += topics[index].total_latency_ns;
        total_gaps += topics[index].seq_gaps;
        total_out_of_order += topics[index].out_of_order;
        total_duplicates += topics[index].duplicates;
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
        if (shared_histograms == false) {
            for (bucket = 0u; bucket < PERF_LATENCY_BUCKETS; bucket++) {
                aggregate[bucket] += topics[index].latency_buckets[bucket];
            }
        }
    }

    if ((end_ns > first_packet_ns) && (first_packet_ns != 0ull)) {
        elapsed_ns = end_ns - first_packet_ns;
        actual_pps = (double)total_packets / ((double)elapsed_ns / 1000000000.0);
        throughput_mbps = ((double)total_bytes * 8.0 * 1000.0) /
                          (double)elapsed_ns;
    }
    cpu_end_us = perf_process_cpu_us();
    if ((end_ns > start_ns) && (cpu_end_us >= cpu_start_us)) {
        cpu_pct = ((double)(cpu_end_us - cpu_start_us) * 100.0) /
                  ((double)(end_ns - start_ns) / 1000.0);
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
                 " out_of_order=%" PRIu64 " duplicates=%" PRIu64
                 " malformed=%" PRIu64
                 " time_errors=%" PRIu64 " over_limit=%" PRIu64
                 " done=%d valid=%d topics=%u topic_size=%u topic_slots=%u"
                 " warmup_ms=%u rx_idle_mode=%s shared_histogram=%d"
                 " cpu_pct=%.3f writers=%u subscriber_id=%u pin_cpu=%d\n",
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
                 total_gaps, total_out_of_order, total_duplicates,
                 total_malformed,
                 total_time_errors, total_over_limit,
                 (done_count == args.topic_count) ? 1 : 0,
                 all_valid ? 1 : 0, (unsigned int)args.topic_count,
                 (unsigned int)args.topic_size, (unsigned int)topic_slots,
                 (unsigned int)args.warmup_ms,
                 (args.rx_idle_mode == PERF_RX_IDLE_SPIN) ? "spin" : "block",
                 shared_histograms ? 1 : 0, cpu_pct,
                 (unsigned int)args.writers,
                 (unsigned int)args.subscriber_id, args.pin_cpu);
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
            unsubscribe_status = plx_unsubscribe(topics[index].plx,
                                                PERF_SUBSCRIPTION_ID);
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
        if ((topics[index].latency_buckets != NULL) &&
            (topics[index].shared_histogram == false)) {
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
