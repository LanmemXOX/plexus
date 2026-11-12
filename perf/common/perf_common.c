/*
 * 创建日期: 2026-11-10
 * 功能: perfTX 与 perfRX 共用参数解析、单调计时和休眠工具。
 * 历史:
 *   2026-11-10 新增 perf 延迟与吞吐对比 demo 的公共实现。
 */

#include "perf_common.h"

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

/*
 * 功能：把参数结构恢复为默认值。
 * 入参 args：待初始化的参数结构；为空时直接返回。
 * 返回值：无。
 * 备注：调用方必须在解析命令行前调用一次。
 */
void perf_args_init(perf_args_t *args)
{
    if (args == NULL) {
        goto out;
    }

    (void)memset(args, 0, sizeof(*args)); /* 返回值仅为目标指针，无需检查 */
    args->topics[0] = PERF_TOPIC_DEFAULT;
    args->topic = PERF_TOPIC_DEFAULT;
    args->topic_count = 1u;
    args->rate_pps = PERF_RATE_DEFAULT;
    args->payload_size = PERF_PAYLOAD_SIZE_DEFAULT;
    args->duration_s = PERF_DURATION_DEFAULT;
    args->timeout_ms = PERF_TIMEOUT_DEFAULT_MS;
    args->spin_us = PERF_SPIN_DEFAULT_US;
    args->help = false;

out:
    return;
}

/*
 * 功能：把十进制字符串解析为限定范围的 uint32_t。
 * 入参 text：十进制字符串；min_value/max_value：允许范围。
 * 入参 value：解析结果输出，不得为空。
 * 返回值：PERF_OK 表示成功；PERF_ERR 表示格式或范围非法。
 * 备注：不接受负号、空串、尾随字符。
 */
int perf_parse_u32(const char *text, uint32_t min_value, uint32_t max_value,
                   uint32_t *value)
{
    unsigned long parsed = 0;
    char *end = NULL;
    int result = PERF_OK;

    if (text == NULL) {
        result = PERF_ERR;
        goto out;
    }
    if (value == NULL) {
        result = PERF_ERR;
        goto out;
    }

    errno = 0;
    parsed = strtoul(text, &end, 10);
    if ((errno == ERANGE) || (end == text) || (*end != '\0')) {
        result = PERF_ERR;
        goto out;
    }
    if (parsed > (unsigned long)max_value) {
        result = PERF_ERR;
        goto out;
    }
    if (parsed < (unsigned long)min_value) {
        result = PERF_ERR;
        goto out;
    }

    *value = (uint32_t)parsed;

out:
    return result;
}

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
                      uint32_t *count)
{
    const char *cursor = NULL;
    char *write_at = NULL;
    size_t text_len = 0;
    size_t token_len = 0;
    size_t separator = 0;
    uint32_t parsed = 0u;
    uint32_t index = 0u;
    int compare_status = 0;
    int result = PERF_OK;

    if ((text == NULL) || (storage == NULL) || (topics == NULL) ||
        (count == NULL)) {
        result = PERF_ERR;
        goto out;
    }
    if (storage_size == 0u) {
        result = PERF_ERR;
        goto out;
    }
    if (max_topics == 0u) {
        result = PERF_ERR;
        goto out;
    }

    text_len = strlen(text);
    if ((text_len == 0u) || (text_len >= storage_size)) {
        result = PERF_ERR;
        goto out;
    }
    (void)memcpy(storage, text, text_len + 1u); /* 已确认目标缓冲区足够 */

    /* 就地切分副本：逗号替换为结束符，跳过空项。
     * 注意游标必须按原始的 token 长度推进（含分隔符），否则写入的结束符
     * 会把游标本身覆盖掉，导致剩余 topic 全部被当成已处理。 */
    cursor = storage;
    write_at = storage;
    while ((*cursor != '\0') && (parsed < max_topics)) {
        token_len = 0u;
        while ((cursor[token_len] != '\0') && (cursor[token_len] != ',')) {
            token_len++;
        }
        if ((token_len == 0u) || (token_len > PLX_MAX_TOPIC)) {
            result = PERF_ERR;
            goto out;
        }
        separator = (cursor[token_len] == ',') ? 1u : 0u;
        (void)memmove(write_at, cursor, token_len); /* 目标不晚于源，可安全前移 */
        write_at[token_len] = '\0';
        topics[parsed] = write_at;
        for (index = 0u; index < parsed; index++) {
            compare_status = strcmp(topics[index], write_at);
            if (compare_status == 0) {
                result = PERF_ERR;
                goto out;
            }
        }
        parsed++;
        write_at += token_len + 1u;
        cursor += token_len + separator;
    }

    if (*cursor != '\0') {
        /* 仍有未切分内容，说明条目数超过 max_topics。 */
        result = PERF_ERR;
        goto out;
    }
    if (parsed == 0u) {
        result = PERF_ERR;
        goto out;
    }

    *count = parsed;

out:
    return result;
}

/*
 * 功能：解析 perfTX/perfRX 共用命令行参数。
 * 入参 argc：参数个数；argv：参数数组。
 * 入参 args：输出参数结构，不得为空。
 * 返回值：PERF_OK 表示成功；PERF_HELP 表示请求帮助；PERF_ERR 表示参数非法。
 * 备注：--rate 在 RX 中只作为配置展示，不参与接收逻辑；--topic 与 --topics
 *       同时出现时以最后一个为准。
 */
int perf_args_parse(int argc, char **argv, perf_args_t *args)
{
    const char *value = NULL;
    uint32_t parsed_value = 0;
    uint32_t topic_count = 0u;
    size_t topic_len = 0;
    int index = 0;
    int parse_status = PERF_OK;
    int compare_status = 0;
    int result = PERF_OK;
    if (args == NULL) {
        result = PERF_ERR;
        goto out;
    }
    if (argv == NULL) {
        result = PERF_ERR;
        goto out;
    }

    for (index = 1; index < argc; index++) {
        value = argv[index];
        compare_status = strcmp(value, "--help");
        if (compare_status == 0) {
            args->help = true;
            result = PERF_HELP;
            goto out;
        }

        compare_status = strcmp(value, "--topic");
        if (compare_status == 0) {
            if ((index + 1) >= argc) {
                (void)fprintf(stderr, "perf: missing value for %s\n", value);
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            index++;
            topic_len = strlen(argv[index]);
            if ((topic_len == 0u) || (topic_len > PLX_MAX_TOPIC)) {
                (void)fprintf(stderr, "perf: topic must be 1..%u bytes\n",
                              (unsigned int)PLX_MAX_TOPIC);
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            args->topics[0] = argv[index];
            args->topic = args->topics[0];
            args->topic_count = 1u;
            continue;
        }

        compare_status = strcmp(value, "--topics");
        if (compare_status == 0) {
            if ((index + 1) >= argc) {
                (void)fprintf(stderr, "perf: missing value for %s\n", value);
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            index++;
            parse_status = perf_topics_parse(argv[index], args->topic_storage,
                                            sizeof(args->topic_storage),
                                            args->topics, PERF_TOPICS_MAX,
                                            &topic_count);
            if (parse_status != PERF_OK) {
                (void)fprintf(stderr,
                              "perf: invalid --topics (1..%u comma separated"
                              " unique topics of 1..%u bytes)\n",
                              (unsigned int)PERF_TOPICS_MAX,
                              (unsigned int)PLX_MAX_TOPIC);
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            args->topic_count = topic_count;
            args->topic = args->topics[0];
            continue;
        }

        compare_status = strcmp(value, "--spin-us");
        if (compare_status == 0) {
            if ((index + 1) >= argc) {
                (void)fprintf(stderr, "perf: missing value for %s\n", value);
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            index++;
            parse_status = perf_parse_u32(argv[index], 0u, PERF_SPIN_MAX_US,
                                          &parsed_value);
            if (parse_status != PERF_OK) {
                (void)fprintf(stderr, "perf: invalid --spin-us\n");
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            args->spin_us = parsed_value;
            args->spin_us_given = true;
            continue;
        }

        compare_status = strcmp(value, "--rate");
        if (compare_status == 0) {
            if ((index + 1) >= argc) {
                (void)fprintf(stderr, "perf: missing value for %s\n", value);
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            index++;
            parse_status = perf_parse_u32(argv[index], 1u, PERF_RATE_MAX,
                                          &parsed_value);
            if (parse_status != PERF_OK) {
                (void)fprintf(stderr, "perf: invalid --rate\n");
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            args->rate_pps = parsed_value;
            continue;
        }

        compare_status = strcmp(value, "--size");
        if (compare_status == 0) {
            if ((index + 1) >= argc) {
                (void)fprintf(stderr, "perf: missing value for %s\n", value);
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            index++;
            parse_status = perf_parse_u32(argv[index], PERF_HEADER_SIZE,
                                          PLX_MAX_PAYLOAD, &parsed_value);
            if (parse_status != PERF_OK) {
                (void)fprintf(stderr, "perf: invalid --size\n");
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            args->payload_size = parsed_value;
            continue;
        }

        compare_status = strcmp(value, "--duration");
        if (compare_status == 0) {
            if ((index + 1) >= argc) {
                (void)fprintf(stderr, "perf: missing value for %s\n", value);
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            index++;
            parse_status = perf_parse_u32(argv[index], 1u, PERF_DURATION_MAX,
                                          &parsed_value);
            if (parse_status != PERF_OK) {
                (void)fprintf(stderr, "perf: invalid --duration\n");
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            args->duration_s = parsed_value;
            continue;
        }

        compare_status = strcmp(value, "--timeout-ms");
        if (compare_status == 0) {
            if ((index + 1) >= argc) {
                (void)fprintf(stderr, "perf: missing value for %s\n", value);
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            index++;
            parse_status = perf_parse_u32(argv[index], 1000u,
                                          PERF_TIMEOUT_MAX_MS, &parsed_value);
            if (parse_status != PERF_OK) {
                (void)fprintf(stderr, "perf: invalid --timeout-ms\n");
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            args->timeout_ms = parsed_value;
            continue;
        }

        (void)fprintf(stderr, "perf: unknown option %s\n", value);
        /* 错误输出失败不改变参数解析结果 */
        result = PERF_ERR;
        goto out;
    }

out:
    return result;
}

/*
 * 功能：打印命令行用法。
 * 入参 program：程序名，可为空。
 * 返回值：无。
 * 备注：输出失败不改变程序退出状态。
 */
void perf_args_print_usage(const char *program)
{
    const char *name = "perf";

    if (program != NULL) {
        name = program;
    }
    (void)printf("Usage: %s [options]\n", name);
    (void)printf("  --topic NAME       single topic, 1..%u bytes, default %s\n",
                 (unsigned int)PLX_MAX_TOPIC, PERF_TOPIC_DEFAULT);
    (void)printf("  --topics A,B,C     up to %u comma separated unique topics;\n",
                 (unsigned int)PERF_TOPICS_MAX);
    (void)printf("                     each topic uses its own plx context\n");
    (void)printf("  --rate PPS         TX target packet rate per topic, "
                 "1..%u, default %u\n",
                 (unsigned int)PERF_RATE_MAX,
                 (unsigned int)PERF_RATE_DEFAULT);
    (void)printf("  --size BYTES       total payload incl 32-byte header, "
                 "%u..%u, default %u\n",
                 (unsigned int)PERF_HEADER_SIZE,
                 (unsigned int)PLX_MAX_PAYLOAD,
                 (unsigned int)PERF_PAYLOAD_SIZE_DEFAULT);
    (void)printf("  --duration SEC     TX send duration, 1..%u, default %u\n",
                 (unsigned int)PERF_DURATION_MAX,
                 (unsigned int)PERF_DURATION_DEFAULT);
    (void)printf("  --timeout-ms MS    RX maximum wait, 1000..%u, default %u\n",
                 (unsigned int)PERF_TIMEOUT_MAX_MS,
                 (unsigned int)PERF_TIMEOUT_DEFAULT_MS);
    (void)printf("  --spin-us US       TX tail spin window replacing the last\n");
    (void)printf("                     sleep slice, 0..%u, default: auto-calibrated\n",
                 (unsigned int)PERF_SPIN_MAX_US);
    (void)printf("                     (0 disables spinning; see README)\n");
    (void)printf("  --help             show this help\n");
}

/*
 * 功能：读取单调时钟当前纳秒值。
 * 入参：无。
 * 返回值：成功返回纳秒值；时钟读取失败返回 0。
 * 备注：同一主机上的所有进程共享 CLOCK_MONOTONIC，可用于单机单向延迟。
 */
uint64_t perf_clock_now_ns(void)
{
    struct timespec now;
    uint64_t result = 0;
    int clock_status = 0;

    (void)memset(&now, 0, sizeof(now)); /* 返回值仅为目标指针，无需检查 */
    clock_status = clock_gettime(CLOCK_MONOTONIC, &now);
    if (clock_status == 0) {
        result = ((uint64_t)now.tv_sec * 1000000000ull) +
                 (uint64_t)now.tv_nsec;
    }

    return result;
}

/*
 * 功能：休眠到指定的单调时钟绝对时刻。
 * 入参 deadline_ns：目标时刻，单位纳秒。
 * 返回值：PERF_OK 表示已到达；PERF_ERR 表示休眠失败或被中断。
 * 备注：使用绝对时钟避免逐包累积调度误差。
 */
int perf_sleep_until_ns(uint64_t deadline_ns)
{
    struct timespec deadline;
    int sleep_status = 0;
    int result = PERF_OK;

    (void)memset(&deadline, 0, sizeof(deadline)); /* 返回值仅为目标指针，无需检查 */
    deadline.tv_sec = (time_t)(deadline_ns / 1000000000ull);
    deadline.tv_nsec = (long)(deadline_ns % 1000000000ull);

    do {
        sleep_status = clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME,
                                       &deadline, NULL);
    } while (sleep_status == EINTR);

    if (sleep_status != 0) {
        result = PERF_ERR;
    }

    return result;
}

/*
 * 功能：自旋到指定的单调时钟绝对时刻。
 * 入参 deadline_ns：目标时刻，单位纳秒。
 * 返回值：PERF_OK 表示已到达；PERF_ERR 表示时钟读取失败。
 * 备注：纯自旋会占满一个 CPU，仅适合毫秒以下的短窗口。
 */
int perf_spin_until_ns(uint64_t deadline_ns)
{
    uint64_t now_ns = 0ull;
    int result = PERF_OK;

    while (true) {
        now_ns = perf_clock_now_ns();
        if (now_ns == 0ull) {
            result = PERF_ERR;
            goto out;
        }
        if (now_ns >= deadline_ns) {
            break;
        }
    }

out:
    return result;
}

/*
 * 功能：按“休眠到窗口起点再自旋”的混合策略等待到目标时刻。
 * 入参 deadline_ns：目标时刻，单位纳秒；spin_ns：末段自旋窗口长度。
 * 返回值：PERF_OK 表示已到达；PERF_ERR 表示休眠或时钟读取失败。
 * 备注：spin_ns 为 0 时退化为纯休眠；窗口大于剩余时间时立即进入自旋。
 */
int perf_wait_until_ns(uint64_t deadline_ns, uint64_t spin_ns)
{
    uint64_t now_ns = 0ull;
    uint64_t remaining_ns = 0ull;
    int sleep_status = PERF_OK;
    int spin_status = PERF_OK;
    int result = PERF_OK;

    now_ns = perf_clock_now_ns();
    if (now_ns == 0ull) {
        result = PERF_ERR;
        goto out;
    }
    if (deadline_ns <= now_ns) {
        /* 目标时刻已过，无需等待；此处必须在休眠分支之前判断。 */
        goto out;
    }
    if (spin_ns == 0ull) {
        result = perf_sleep_until_ns(deadline_ns);
        goto out;
    }

    remaining_ns = deadline_ns - now_ns;
    if (spin_ns >= remaining_ns) {
        /* 剩余时间已落在自旋窗口内，直接自旋收尾。 */
        result = perf_spin_until_ns(deadline_ns);
        goto out;
    }

    sleep_status = perf_sleep_until_ns(deadline_ns - spin_ns);
    if (sleep_status != PERF_OK) {
        result = PERF_ERR;
        goto out;
    }
    spin_status = perf_spin_until_ns(deadline_ns);
    if (spin_status != PERF_OK) {
        result = PERF_ERR;
        goto out;
    }

out:
    return result;
}

/*
 * 功能：标定本机 clock_nanosleep 的唤醒过冲，给出建议的自旋窗口。
 * 入参 samples：要采集的睡眠次数；至少 16 次才具备统计意义。
 * 返回值：成功返回建议的自旋窗口（单位微秒）；时钟读取失败返回默认值。
 * 备注：按 1 ms 睡眠采样并取 99 分位过冲，再上浮 25% 作为余量，最后钳制到
 *       PERF_SPIN_MIN_US..PERF_SPIN_MAX_US；测量结果直接决定混合等待的窗口，
 *       因此每次运行性能测试都会反映当下宿主机的实际唤醒特性。
 */
uint32_t perf_spin_calibrate(uint32_t samples)
{
    enum { STACK_SAMPLES = 256 };
    uint64_t overrun[STACK_SAMPLES];
    uint64_t deadline_ns = 0ull;
    uint64_t wake_ns = 0ull;
    uint64_t overrun_ns = 0ull;
    uint32_t effective = 0u;
    uint32_t index = 0u;
    uint32_t sorted_index = 0u;
    uint32_t suggested = 0u;
    uint32_t result = PERF_SPIN_DEFAULT_US;
    int sleep_status = PERF_OK;

    (void)memset(overrun, 0, sizeof(overrun)); /* 返回值仅为目标地址，无需处理。 */
    if (samples < 16u) {
        samples = 16u;
    }
    if (samples > (uint32_t)STACK_SAMPLES) {
        samples = (uint32_t)STACK_SAMPLES;
    }
    effective = samples;

    for (index = 0u; index < effective; index++) {
        deadline_ns = perf_clock_now_ns() + PERF_SPIN_CALIB_SLEEP_NS;
        if (deadline_ns <= PERF_SPIN_CALIB_SLEEP_NS) {
            /* 时钟不可用时保留兜底值。 */
            goto out;
        }
        sleep_status = perf_sleep_until_ns(deadline_ns);
        if (sleep_status != PERF_OK) {
            goto out;
        }
        wake_ns = perf_clock_now_ns();
        if (wake_ns == 0ull) {
            goto out;
        }
        overrun_ns = (wake_ns > deadline_ns) ? (wake_ns - deadline_ns) : 0ull;
        overrun[index] = overrun_ns;
    }

    /* 取 99 分位：先做插入排序，样本量只有数百，开销可忽略。 */
    for (index = 1u; index < effective; index++) {
        overrun_ns = overrun[index];
        sorted_index = index;
        while ((sorted_index > 0u) && (overrun[sorted_index - 1u] > overrun_ns)) {
            overrun[sorted_index] = overrun[sorted_index - 1u];
            sorted_index--;
        }
        overrun[sorted_index] = overrun_ns;
    }
    overrun_ns = overrun[(effective * 99u) / 100u];
    /* 上浮 25% 余量，再把纳秒换算为微秒。 */
    overrun_ns = overrun_ns + (overrun_ns / 4u);
    suggested = (uint32_t)(overrun_ns / 1000ull);
    if (suggested < PERF_SPIN_MIN_US) {
        suggested = PERF_SPIN_MIN_US;
    }
    if (suggested > PERF_SPIN_MAX_US) {
        suggested = PERF_SPIN_MAX_US;
    }
    result = suggested;

out:
    return result;
}
