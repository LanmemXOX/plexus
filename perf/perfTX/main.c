/*
 * 创建日期: 2026-11-10
 * 功能: perfTX 按目标包速和包长发送带单调时间戳的测试报文。
 * 历史:
 *   2026-11-10 新增延迟与吞吐对比 perf demo 的发送端。
 *   2026-11-11 支持单进程多 topic：每个 topic 独占一个 plx 上下文，
 *              限速改为休眠加末段自旋的混合等待。
 *   2026-11-16 增加 plx_topic_init，适配 shared memory 的固定 topic 区域。
 *   2026-11-24 新增 --print-topic-size-min，输出由协议布局推导的最小区域。
 *   2026-11-25 测量稳定性改造：正式计时前先跑一段不计入统计的预热；
 *              预热与正式窗口共用同一套限速发送逻辑；补充 CPU 时间输出。
 *   2026-11-25 拓扑扩展：reserved 字段承载 writer_id；新增 --again-mode
 *              （stall 默认 / drop）、--cpu 绑定与启动栅栏，并输出槽数、
 *              again_count 与 again_wait_ms。
 *   2026-12-03 v0.1.5 改为单上下文多 topic。
 *   2026-12-04 支持 >=1Gpps 的不限速目标；窗口按墙钟收口，避免
 *              1ns 目标间隔导致发送窗口不结束。
 */

#include "perf_common.h"

#include <inttypes.h>
#include <sched.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

#define PERF_TX_TOPIC_MAX PERF_TOPICS_MAX

/* 单个 topic 的发送状态：限速时刻与独立统计。 */
typedef struct perf_tx_topic_s {
    const char *name;
    uint64_t next_target_ns;
    uint64_t seq;
    uint64_t packets;
    uint64_t bytes;
    uint64_t pub_errors;
    uint64_t again_count;
    uint64_t again_wait_ns;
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

/* 一发送窗口的执行参数：把预热与正式计时共用同一套限速逻辑。 */
typedef struct perf_tx_window_s {
    plx_ctx_t *plx;
    perf_tx_topic_t *topics;
    uint32_t topic_count;
    perf_header_t *header;
    uint8_t *payload;
    const perf_args_t *args;
    uint64_t spin_ns;
    uint16_t flags;      /* 数据帧或预热帧 */
    bool count_stats;    /* 正式窗口才累计包数与字节数 */
} perf_tx_window_t;

/*
 * 功能：在给定时间窗口内按目标节奏发送报文。
 * 入参 win：发送窗口参数，不得为空。
 * 入参 window_start_ns：窗口起点（单调时钟）；window_end_ns：窗口终点。
 * 返回值：PERF_OK 表示窗口内没有致命错误；PERF_ERR 表示等待、时钟或
 *         非背压类发送失败。
 * 备注：按绝对目标时刻调度，落后时不补发，以便观察实际可达速率；接收队列
 *       满时按背压重试最多 1 s，避免接收端停止后永久卡住。
 */
static int perf_tx_run_window(const perf_tx_window_t *win,
                              uint64_t window_start_ns,
                              uint64_t window_end_ns)
{
    uint64_t now_ns = 0ull;
    uint64_t interval_ns = 0ull;
    uint64_t again_start_ns = 0ull;
    uint64_t again_wait_ns = 0ull;
    uint64_t again_deadline_ns = 0ull;
    uint32_t index = 0u;
    uint32_t picked = 0u;
    int pub_status = PLX_OK;
    int wait_status = PERF_OK;
    int result = PERF_OK;
    bool again_seen = false;

    if ((win == NULL) || (win->plx == NULL) || (win->topics == NULL) || (win->header == NULL) ||
        (win->payload == NULL) || (win->args == NULL)) {
        result = PERF_ERR;
        goto out;
    }
    interval_ns = 1000000000ull / (uint64_t)win->args->rate_pps;
    if (interval_ns == 0ull) {
        /* 目标速率高于 1Gpps 时按 1ns 间隔推进目标时刻，实际由发送路径限速。 */
        interval_ns = 1ull;
    }
    for (index = 0u; index < win->topic_count; index++) {
        win->topics[index].seq = 1u;
        win->topics[index].next_target_ns = window_start_ns;
    }
    win->header->flags = win->flags;

    while (true) {
        picked = perf_tx_pick(win->topics, win->topic_count, window_end_ns);
        if (picked >= win->topic_count) {
            break;
        }
        wait_status = perf_wait_until_ns(win->topics[picked].next_target_ns,
                                         win->spin_ns);
        if (wait_status != PERF_OK) {
            result = PERF_ERR;
            break;
        }
        now_ns = perf_clock_now_ns();
        if (now_ns == 0ull) {
            result = PERF_ERR;
            break;
        }
        /* 目标速率高于 1Gpps 时 next_target 仍可能小于窗口右边界，必须按墙钟收口。 */
        if (now_ns >= window_end_ns) {
            break;
        }

        win->header->seq = win->topics[picked].seq;
        win->header->tx_ns = now_ns;
        (void)memcpy(win->payload, win->header, sizeof(*win->header));
        /* 背压处理分两种模式：
         *   stall（默认）一直等到队列接受为止，上限取 --timeout-ms，超限
         *     视为致命错误——绝不把「被背压卡住」伪装成 seq gap。
         *   drop（仅在显式指定时）重试到「1 秒」或窗口末尾的较早者后放弃
         *     该序号，因此会产生真实空洞，不能用于吞吐结论。 */
        again_start_ns = now_ns;
        again_wait_ns = 0ull;
        again_seen = false;
        if (win->args->again_mode == PERF_AGAIN_DROP) {
            again_deadline_ns = now_ns + 1000000000ull;
            if (again_deadline_ns > window_end_ns) {
                again_deadline_ns = window_end_ns;
            }
        } else {
            again_deadline_ns = now_ns + ((uint64_t)win->args->timeout_ms *
                                          1000000ull);
        }
        for (;;) {
            pub_status = plx_pub(win->plx, win->topics[picked].name,
                                 win->payload, win->args->payload_size);
            if (pub_status != PLX_ERR_BUSY) {
                break;
            }
            again_seen = true;
            if (win->count_stats == true) {
                win->topics[picked].again_count++;
            }
            now_ns = perf_clock_now_ns();
            if (now_ns == 0ull) {
                result = PERF_ERR;
                break;
            }
            if (now_ns >= again_deadline_ns) {
                if (win->args->again_mode == PERF_AGAIN_STALL) {
                    /* stall 模式不允许放弃：超时说明接收端在 --timeout-ms 内
                     * 始终没有腾出空间，按致命错误上报，避免把背压伪装成
                     * 序号空洞。 */
                    (void)fprintf(stderr,
                                  "perfTX: plx_pub stalled on %s for %" PRIu64
                                  " ms\n",
                                  win->topics[picked].name,
                                  (uint64_t)((now_ns - again_start_ns) /
                                             1000000ull));
                    /* 错误输出失败不改变发送结果 */
                    result = PERF_ERR;
                }
                break;
            }
            (void)sched_yield();
        }
        if (result == PERF_ERR) {
            break;
        }
        if ((again_seen == true) && (win->count_stats == true)) {
            if (now_ns > again_start_ns) {
                again_wait_ns = now_ns - again_start_ns;
            }
            win->topics[picked].again_wait_ns += again_wait_ns;
        }
        if (pub_status == PLX_OK) {
            if (win->count_stats == true) {
                win->topics[picked].packets++;
                win->topics[picked].bytes +=
                    (uint64_t)win->args->payload_size;
            }
        } else if (pub_status == PLX_ERR_BUSY) {
            /* 只有 drop 模式会走到这里；stall 模式的超限在上面的循环里
             * 已经按致命错误处理。 */
            if (win->count_stats == true) {
                win->topics[picked].pub_errors++;
            }
        } else {
            if (win->count_stats == true) {
                win->topics[picked].pub_errors++;
            }
            (void)fprintf(stderr, "perfTX: plx_pub failed on %s: %d\n",
                          win->topics[picked].name, pub_status);
            /* 错误输出失败不改变发送结果 */
            result = PERF_ERR;
            break;
        }
        win->topics[picked].seq++;
        win->topics[picked].next_target_ns =
            window_start_ns + ((win->topics[picked].seq - 1u) * interval_ns);
    }

out:
    return result;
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
    uint64_t spin_ns = 0;
    uint64_t warm_start_ns = 0;
    uint64_t elapsed_ns = 0;
    uint64_t sent_packets = 0;
    uint64_t sent_bytes = 0;
    uint64_t pub_errors = 0;
    uint64_t end_sent_count = 0;
    uint64_t retry_deadline_ns = 0;
    uint64_t cpu_start_us = 0;
    uint64_t cpu_end_us = 0;
    uint64_t cpu_start_wall_ns = 0;
    uint64_t cpu_end_wall_ns = 0;
    uint64_t barrier_ns = 0ull;
    uint64_t warm_end_ns = 0ull;
    uint64_t again_count_total = 0u;
    uint64_t again_wait_total_ns = 0u;
    uint64_t page_size = 0u;
    uint32_t topic_slots = 0u;
    perf_tx_window_t window;
    double cpu_pct = 0.0;
    plx_ctx_t *plx = NULL;
    uint32_t opened = 0u;
    uint32_t end_retry = 0u;
    uint32_t index = 0u;
    int parse_status = PERF_OK;
    int pub_status = PLX_OK;
    int init_status = PLX_OK;
    int wait_status = PERF_OK;
    int warm_status = PERF_OK;
    int send_status = PERF_OK;
    int bind_status = PERF_OK;
    int barrier_status = PERF_OK;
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

    (void)memset(topics, 0, sizeof(topics)); /* 返回值仅为目标指针，无需检查 */
    (void)memset(payload, 0xA5, sizeof(payload)); /* 报文头之后填充固定模式 */
    (void)memset(&header, 0, sizeof(header)); /* 返回值仅为目标指针，无需检查 */

    /* 记录实际区域大小推导出的槽数，便于报告里区分「名义 topic-size」与
     * 「真正可用的环形深度」。共享内存后端按页向上取整，12512 名义值只有
     * 2 槽，多订阅者场景必须放大。 */
    page_size = (uint64_t)sysconf(_SC_PAGESIZE);
    topic_slots = perf_topic_slot_count(args.topic_size, (uint32_t)page_size);
    header.magic = PERF_MAGIC;
    header.version = PERF_VERSION;
    header.flags = PERF_FLAG_DATA;
    header.payload_size = args.payload_size;
    /* v2 协议：reserved 是发布者标识，多写者场景由 --writer-id 指定。 */
    header.reserved = args.writer_id;

    /* 拓扑脚本按轮转给出 --cpu；未指定时保持进程原有亲和性。 */
    if (args.pin_cpu != PERF_CPU_NONE) {
        bind_status = perf_cpu_bind(args.pin_cpu);
        if (bind_status != PERF_OK) {
            failed = true;
            goto cleanup;
        }
    }

    /* 未显式给出 --spin-us 时按本机实测唤醒过冲标定，避免固定常量在虚拟化
     * 宿主机上偏小而失效。 */
    if (args.spin_us_given == false) {
        args.spin_us = perf_spin_calibrate(PERF_SPIN_CALIB_SAMPLES);
    }

    /* 一个进程一个上下文，所有 topic 共享同一条控制连接。 */
    plx = plx_open(NULL);
    if (plx == NULL) {
        (void)fprintf(stderr, "perfTX: plx_open failed\n");
        /* 错误输出失败不改变退出状态 */
        failed = true;
        goto cleanup;
    }
    for (index = 0u; index < args.topic_count; index++) {
        topics[index].name = args.topics[index];
        init_status = plx_topic_init(plx, topics[index].name,
                                     (size_t)args.topic_size);
        if (init_status != PLX_OK) {
            (void)fprintf(stderr,
                          "perfTX: plx_topic_init failed for %s: %d\n",
                          topics[index].name, init_status);
            /* 错误输出失败不改变退出状态 */
            failed = true;
            goto cleanup;
        }
        opened++;
    }

    spin_ns = (uint64_t)args.spin_us * 1000ull;
    (void)memset(&window, 0, sizeof(window)); /* 返回值仅为目标指针，无需检查 */
    window.plx = plx;
    window.topics = topics;
    window.topic_count = args.topic_count;
    window.header = &header;
    window.payload = payload;
    window.args = &args;
    window.spin_ns = spin_ns;
    window.flags = PERF_FLAG_DATA;
    window.count_stats = true;

    /* 启动栅栏：等全部写者与订阅者登记完毕后，由一个统一时间戳放行。这样
     * 第一帧不会落在订阅者注册完成之前（共享内存后端在 active_subscribers
     * 为 0 时会把发布静默丢弃），多写者也不会各自错开计时窗口。 */
    if (args.barrier_path != NULL) {
        barrier_status = perf_barrier_sync(args.barrier_path, args.barrier_tag,
                                           args.barrier_expect,
                                           args.timeout_ms,
                                           (uint64_t)args.barrier_lead_ms *
                                               1000000ull,
                                           &barrier_ns);
        if (barrier_status != PERF_OK) {
            failed = true;
            goto cleanup;
        }
    } else {
        barrier_ns = perf_clock_now_ns();
        if (barrier_ns == 0ull) {
            (void)fprintf(stderr, "perfTX: clock_gettime failed\n");
            /* 错误输出失败不改变退出状态 */
            failed = true;
            goto cleanup;
        }
    }

    /* 预热：正式计时前先按同一节奏发一段，让套接字路径、分支预测与缓存进入
     * 稳态；预热帧不计入任何统计，因此不会污染吞吐与延迟数字。预热从栅栏
     * 放行时刻开始，保证所有进程看到同一个窗口边界。 */
    if (args.warmup_ms > 0u) {
        warm_start_ns = barrier_ns;
        warm_end_ns = warm_start_ns + ((uint64_t)args.warmup_ms *
                                       1000000ull);
        window.flags = PERF_FLAG_WARMUP;
        window.count_stats = false;
        warm_status = perf_tx_run_window(&window, warm_start_ns, warm_end_ns);
        window.flags = PERF_FLAG_DATA;
        window.count_stats = true;
        if (warm_status != PERF_OK) {
            failed = true;
            goto cleanup;
        }
        start_ns = warm_end_ns;
    } else {
        start_ns = barrier_ns;
    }
    cpu_start_us = perf_process_cpu_us();
    cpu_start_wall_ns = start_ns;
    end_ns = start_ns + ((uint64_t)args.duration_s * 1000000000ull);

    send_status = perf_tx_run_window(&window, start_ns, end_ns);
    if (send_status != PERF_OK) {
        failed = true;
    }

    /* 等待发送窗口结束，使 actual_pps 的分母完整覆盖 --duration。 */
    if (failed == false) {
        wait_status = perf_sleep_until_ns(end_ns);
        if (wait_status != PERF_OK) {
            failed = true;
        }
    }
    cpu_end_us = perf_process_cpu_us();
    cpu_end_wall_ns = perf_clock_now_ns();
    if ((cpu_end_wall_ns > cpu_start_wall_ns) &&
        (cpu_end_us >= cpu_start_us)) {
        cpu_pct = ((double)(cpu_end_us - cpu_start_us) * 100.0) /
                  ((double)(cpu_end_wall_ns - cpu_start_wall_ns) / 1000.0);
    }

    /* 结束帧让 RX 精确退出，不依赖固定超时猜测。 */
    header.flags = PERF_FLAG_END;
    header.payload_size = PERF_HEADER_SIZE;
    header.seq = 0u;
    for (index = 0u; index < opened; index++) {
        header.tx_ns = perf_clock_now_ns();
        (void)memcpy(payload, &header, sizeof(header)); /* 目标缓冲区非空且足够 */
        for (end_retry = 0u; end_retry < 1000u; end_retry++) {
            pub_status = plx_pub(plx, topics[index].name, payload,
                                 PERF_HEADER_SIZE);
            if (pub_status != PLX_ERR_BUSY) {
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
        again_count_total += topics[index].again_count;
        again_wait_total_ns += topics[index].again_wait_ns;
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
                 " topic_size=%u topic_slots=%u"
                 " duration_s=%u topics=%u target_total_pps=%.3f"
                 " end_topics=%" PRIu64 " spin_us=%u warmup_ms=%u"
                 " cpu_pct=%.3f writer_id=%u writers=%u pin_cpu=%d"
                 " again_mode=%s again_count=%" PRIu64
                 " again_wait_ms=%.3f\n",
                 sent_packets, sent_bytes, elapsed_ns, actual_pps,
                 throughput_mbps, pub_errors, all_ended ? 1 : 0,
                 (unsigned int)args.rate_pps,
                 (unsigned int)args.payload_size,
                 (unsigned int)args.topic_size,
                 (unsigned int)topic_slots,
                 (unsigned int)args.duration_s,
                 (unsigned int)args.topic_count, total_target_pps,
                 end_sent_count, (unsigned int)args.spin_us,
                 (unsigned int)args.warmup_ms, cpu_pct,
                 (unsigned int)args.writer_id,
                 (unsigned int)args.writers, args.pin_cpu,
                 (args.again_mode == PERF_AGAIN_DROP) ? "drop" : "stall",
                 again_count_total,
                 (double)again_wait_total_ns / 1000000.0);
    /* 输出失败不影响已经完成的发送结果 */

cleanup:
    if (plx != NULL) {
        (void)plx_close(plx); /* 关闭失败无法恢复，忽略返回值 */
        plx = NULL;
    }

out:
    if (failed == true) {
        result = 1;
    }

    return result;
}
