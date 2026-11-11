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
    args->topic = PERF_TOPIC_DEFAULT;
    args->rate_pps = PERF_RATE_DEFAULT;
    args->payload_size = PERF_PAYLOAD_SIZE_DEFAULT;
    args->duration_s = PERF_DURATION_DEFAULT;
    args->timeout_ms = PERF_TIMEOUT_DEFAULT_MS;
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
 * 功能：解析 perfTX/perfRX 共用命令行参数。
 * 入参 argc：参数个数；argv：参数数组。
 * 入参 args：输出参数结构，不得为空。
 * 返回值：PERF_OK 表示成功；PERF_HELP 表示请求帮助；PERF_ERR 表示参数非法。
 * 备注：--rate 在 RX 中只作为配置展示，不参与接收逻辑。
 */
int perf_args_parse(int argc, char **argv, perf_args_t *args)
{
    const char *value = NULL;
    uint32_t parsed_value = 0;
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
            args->topic = argv[index];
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
    (void)printf("  --topic NAME       topic, 1..64 bytes, default %s\n",
                 PERF_TOPIC_DEFAULT);
    (void)printf("  --rate PPS         TX target packet rate, 1..%u, default %u\n",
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
