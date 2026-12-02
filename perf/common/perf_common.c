/*
 * 创建日期: 2026-11-10
 * 功能: perfTX 与 perfRX 共用参数解析、单调计时和休眠工具。
 * 历史:
 *   2026-11-10 新增 perf 延迟与吞吐对比 demo 的公共实现。
 *   2026-11-24 新增 --print-topic-size-min，供启动脚本查询布局推导的下限。
 */

#define _GNU_SOURCE 1 /* CPU_ZERO/CPU_SET 与 sched_setaffinity 需要 GNU 扩展 */

#include "perf_common.h"

#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <sched.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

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
    args->topic_size = PERF_TOPIC_SIZE_DEFAULT;
    args->duration_s = PERF_DURATION_DEFAULT;
    args->timeout_ms = PERF_TIMEOUT_DEFAULT_MS;
    args->spin_us = PERF_SPIN_DEFAULT_US;
    args->warmup_ms = PERF_WARMUP_DEFAULT_MS;
    args->rx_idle_mode = PERF_RX_IDLE_MODE_DEFAULT;
    args->again_mode = PERF_AGAIN_MODE_DEFAULT;
    args->writers = 1u;
    args->subscribers = 1u;
    args->writer_id = 0u;
    args->subscriber_id = 0u;
    args->cpu_count = 0u;
    args->pin_cpu = PERF_CPU_NONE;
    args->pin_none = false;
    args->barrier_path = NULL;
    args->barrier_tag = NULL;
    args->barrier_expect = 0u;
    args->barrier_lead_ms = PERF_BARRIER_LEAD_DEFAULT_MS;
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
 * 返回值：PERF_OK 表示成功；PERF_HELP 表示请求帮助；
 *         PERF_PRINT_TOPIC_SIZE_MIN 表示请求打印 topic 区域下限；
 *         PERF_ERR 表示参数非法。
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
        compare_status = strcmp(value, "--print-topic-size-min");
        if (compare_status == 0) {
            result = PERF_PRINT_TOPIC_SIZE_MIN;
            goto out;
        }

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

        compare_status = strcmp(value, "--warmup-ms");
        if (compare_status == 0) {
            if ((index + 1) >= argc) {
                (void)fprintf(stderr, "perf: missing value for %s\n", value);
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            index++;
            parse_status = perf_parse_u32(argv[index], 0u, PERF_WARMUP_MAX_MS,
                                          &parsed_value);
            if (parse_status != PERF_OK) {
                (void)fprintf(stderr, "perf: invalid --warmup-ms\n");
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            args->warmup_ms = parsed_value;
            continue;
        }

        compare_status = strcmp(value, "--rx-idle-mode");
        if (compare_status == 0) {
            if ((index + 1) >= argc) {
                (void)fprintf(stderr, "perf: missing value for %s\n", value);
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            index++;
            compare_status = strcmp(argv[index], "spin");
            if (compare_status == 0) {
                args->rx_idle_mode = PERF_RX_IDLE_SPIN;
                continue;
            }
            compare_status = strcmp(argv[index], "block");
            if (compare_status == 0) {
                args->rx_idle_mode = PERF_RX_IDLE_BLOCK;
                continue;
            }
            (void)fprintf(stderr, "perf: --rx-idle-mode must be spin or block\n");
            /* 错误输出失败不改变参数解析结果 */
            result = PERF_ERR;
            goto out;
        }

        compare_status = strcmp(value, "--again-mode");
        if (compare_status == 0) {
            if ((index + 1) >= argc) {
                (void)fprintf(stderr, "perf: missing value for %s\n", value);
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            index++;
            compare_status = strcmp(argv[index], "stall");
            if (compare_status == 0) {
                args->again_mode = PERF_AGAIN_STALL;
                continue;
            }
            compare_status = strcmp(argv[index], "drop");
            if (compare_status == 0) {
                args->again_mode = PERF_AGAIN_DROP;
                continue;
            }
            (void)fprintf(stderr, "perf: --again-mode must be stall or drop\n");
            /* 错误输出失败不改变参数解析结果 */
            result = PERF_ERR;
            goto out;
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

        compare_status = strcmp(value, "--topic-size");
        if (compare_status == 0) {
            if ((index + 1) >= argc) {
                (void)fprintf(stderr, "perf: missing value for %s\n", value);
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            index++;
            parse_status = perf_parse_u32(argv[index], PERF_TOPIC_SIZE_MIN,
                                          PERF_TOPIC_SIZE_MAX, &parsed_value);
            if (parse_status != PERF_OK) {
                (void)fprintf(stderr, "perf: invalid --topic-size\n");
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            args->topic_size = parsed_value;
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

        compare_status = strcmp(value, "--cpus");
        if (compare_status == 0) {
            if ((index + 1) >= argc) {
                (void)fprintf(stderr, "perf: missing value for %s\n", value);
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            index++;
            parse_status = perf_cpus_parse(argv[index], args->cpu_list,
                                           PERF_CPUS_MAX, &args->cpu_count);
            if (parse_status != PERF_OK) {
                (void)fprintf(stderr, "perf: invalid --cpus %s\n", argv[index]);
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            continue;
        }

        compare_status = strcmp(value, "--writers");
        if (compare_status == 0) {
            if ((index + 1) >= argc) {
                (void)fprintf(stderr, "perf: missing value for %s\n", value);
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            index++;
            parse_status = perf_parse_u32(argv[index], 1u, PERF_WRITERS_MAX,
                                          &parsed_value);
            if (parse_status != PERF_OK) {
                (void)fprintf(stderr, "perf: --writers must be 1..%u\n",
                              (unsigned int)PERF_WRITERS_MAX);
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            args->writers = parsed_value;
            continue;
        }

        compare_status = strcmp(value, "--subscribers");
        if (compare_status == 0) {
            if ((index + 1) >= argc) {
                (void)fprintf(stderr, "perf: missing value for %s\n", value);
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            index++;
            parse_status = perf_parse_u32(argv[index], 1u, PERF_SUBSCRIBERS_MAX,
                                          &parsed_value);
            if (parse_status != PERF_OK) {
                (void)fprintf(stderr, "perf: --subscribers must be 1..%u\n",
                              (unsigned int)PERF_SUBSCRIBERS_MAX);
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            args->subscribers = parsed_value;
            continue;
        }

        compare_status = strcmp(value, "--writer-id");
        if (compare_status == 0) {
            if ((index + 1) >= argc) {
                (void)fprintf(stderr, "perf: missing value for %s\n", value);
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            index++;
            parse_status = perf_parse_u32(argv[index], 0u, PERF_WRITERS_MAX - 1u,
                                          &parsed_value);
            if (parse_status != PERF_OK) {
                (void)fprintf(stderr, "perf: --writer-id must be 0..%u\n",
                              (unsigned int)(PERF_WRITERS_MAX - 1u));
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            args->writer_id = parsed_value;
            continue;
        }

        compare_status = strcmp(value, "--subscriber-id");
        if (compare_status == 0) {
            if ((index + 1) >= argc) {
                (void)fprintf(stderr, "perf: missing value for %s\n", value);
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            index++;
            parse_status = perf_parse_u32(argv[index], 0u,
                                          PERF_SUBSCRIBERS_MAX - 1u,
                                          &parsed_value);
            if (parse_status != PERF_OK) {
                (void)fprintf(stderr, "perf: --subscriber-id must be 0..%u\n",
                              (unsigned int)(PERF_SUBSCRIBERS_MAX - 1u));
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            args->subscriber_id = parsed_value;
            continue;
        }

        compare_status = strcmp(value, "--cpu");
        if (compare_status == 0) {
            if ((index + 1) >= argc) {
                (void)fprintf(stderr, "perf: missing value for %s\n", value);
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            index++;
            parse_status = perf_parse_u32(argv[index], 0u, 65535u,
                                          &parsed_value);
            if (parse_status != PERF_OK) {
                (void)fprintf(stderr, "perf: invalid --cpu\n");
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            args->pin_cpu = (int)parsed_value;
            continue;
        }

        compare_status = strcmp(value, "--pin");
        if (compare_status == 0) {
            if ((index + 1) >= argc) {
                (void)fprintf(stderr, "perf: missing value for %s\n", value);
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            index++;
            compare_status = strcmp(argv[index], "none");
            if (compare_status == 0) {
                args->pin_none = true;
                continue;
            }
            compare_status = strcmp(argv[index], "round-robin");
            if (compare_status == 0) {
                args->pin_none = false;
                continue;
            }
            (void)fprintf(stderr, "perf: --pin must be round-robin or none\n");
            /* 错误输出失败不改变参数解析结果 */
            result = PERF_ERR;
            goto out;
        }

        compare_status = strcmp(value, "--barrier-path");
        if (compare_status == 0) {
            if ((index + 1) >= argc) {
                (void)fprintf(stderr, "perf: missing value for %s\n", value);
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            index++;
            args->barrier_path = argv[index];
            continue;
        }

        compare_status = strcmp(value, "--barrier-tag");
        if (compare_status == 0) {
            if ((index + 1) >= argc) {
                (void)fprintf(stderr, "perf: missing value for %s\n", value);
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            index++;
            args->barrier_tag = argv[index];
            continue;
        }

        compare_status = strcmp(value, "--barrier-expect");
        if (compare_status == 0) {
            if ((index + 1) >= argc) {
                (void)fprintf(stderr, "perf: missing value for %s\n", value);
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            index++;
            parse_status = perf_parse_u32(argv[index], 1u,
                                          PERF_BARRIER_EXPECT_MAX,
                                          &parsed_value);
            if (parse_status != PERF_OK) {
                (void)fprintf(stderr, "perf: invalid --barrier-expect\n");
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            args->barrier_expect = parsed_value;
            continue;
        }

        compare_status = strcmp(value, "--barrier-lead-ms");
        if (compare_status == 0) {
            if ((index + 1) >= argc) {
                (void)fprintf(stderr, "perf: missing value for %s\n", value);
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            index++;
            parse_status = perf_parse_u32(argv[index], 0u,
                                          PERF_BARRIER_LEAD_MAX_MS,
                                          &parsed_value);
            if (parse_status != PERF_OK) {
                (void)fprintf(stderr, "perf: invalid --barrier-lead-ms\n");
                /* 错误输出失败不改变参数解析结果 */
                result = PERF_ERR;
                goto out;
            }
            args->barrier_lead_ms = parsed_value;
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
    (void)printf("  --topic-size BYTES shared-memory region per topic, "
                 "%u..%u, default %u\n",
                 (unsigned int)PERF_TOPIC_SIZE_MIN,
                 (unsigned int)PERF_TOPIC_SIZE_MAX,
                 (unsigned int)PERF_TOPIC_SIZE_DEFAULT);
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
    (void)printf("  --warmup-ms MS     TX warm-up before timing starts, "
                 "0..%u, default %u\n",
                 (unsigned int)PERF_WARMUP_MAX_MS,
                 (unsigned int)PERF_WARMUP_DEFAULT_MS);
    (void)printf("                     (warm-up frames are not counted by RX)\n");
    (void)printf("  --rx-idle-mode M   RX idle policy after the queue drains: "
                 "block|spin,\n");
    (void)printf("                     default block (spin keeps one core busy)\n");
    (void)printf("  --again-mode M     TX policy when plx_pub returns BUSY (legacy AGAIN): "
                 "stall|drop,\n");
    (void)printf("                     default stall (wait until accepted, "
                 "count again_wait_ms)\n");
    (void)printf("  --cpus LIST        CPU set for this process, e.g. 0 / 0,1 / "
                 "0-3;\n");
    (void)printf("                     default: the process affinity set\n");
    (void)printf("  --cpu N            bind this process to one CPU; "
                 "default: no binding\n");
    (void)printf("  --pin M            round-robin|none, default round-robin "
                 "(run_topology.sh)\n");
    (void)printf("  --writers N        publisher processes on one topic, "
                 "1..%u, default 1\n",
                 (unsigned int)PERF_WRITERS_MAX);
    (void)printf("  --subscribers N    subscriber processes on one topic, "
                 "1..%u, default 1\n",
                 (unsigned int)PERF_SUBSCRIBERS_MAX);
    (void)printf("  --writer-id N      this publisher's id, 0..%u, default 0 "
                 "(written to header reserved)\n",
                 (unsigned int)(PERF_WRITERS_MAX - 1u));
    (void)printf("  --subscriber-id N  this subscriber's id, 0..%u, default 0\n",
                 (unsigned int)(PERF_SUBSCRIBERS_MAX - 1u));
    (void)printf("  --print-topic-size-min  print the layout-derived "
                 "--topic-size lower bound\n");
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

/*
 * 功能：读取本进程累计消耗的 CPU 时间。
 * 入参：无。
 * 返回值：成功返回累计 CPU 时间（单位微秒）；读取失败返回 0。
 * 备注：基于 CLOCK_PROCESS_CPUTIME_ID，用于计算该进程在统计区间内的 CPU
 *       占用率。
 */
uint64_t perf_process_cpu_us(void)
{
    struct timespec now;
    uint64_t result = 0;
    int clock_status = 0;

    (void)memset(&now, 0, sizeof(now)); /* 返回值仅为目标指针，无需检查 */
    clock_status = clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &now);
    if (clock_status == 0) {
        result = ((uint64_t)now.tv_sec * 1000000ull) +
                 ((uint64_t)now.tv_nsec / 1000ull);
    }

    return result;
}

/*
 * 功能：解析一个 CPU 片段，如 "3" 或 "0-3"。
 * 入参 text：片段文本，已由调用方按逗号截断，不得为空。
 * 入参 range_start/range_end：输出区间端点，两端都含。
 * 返回值：PERF_OK 表示成功；PERF_ERR 表示格式非法或区间反向。
 * 备注：只接受十进制数字与至多一个连字符；区间上限由调用方继续检查。
 */
static int perf_cpus_parse_range(const char *text, unsigned long *range_start,
                                 unsigned long *range_end)
{
    const char *dash = NULL;
    const char *digit = NULL;
    unsigned long start_value = 0ul;
    unsigned long end_value = 0ul;
    size_t prefix_len = 0u;
    int result = PERF_OK;

    if (text == NULL) {
        result = PERF_ERR;
        goto out;
    }
    if (range_start == NULL) {
        result = PERF_ERR;
        goto out;
    }
    if (range_end == NULL) {
        result = PERF_ERR;
        goto out;
    }
    if (*text == '\0') {
        result = PERF_ERR;
        goto out;
    }

    dash = strchr(text, '-');
    prefix_len = (dash == NULL) ? strlen(text) : (size_t)(dash - text);
    if (prefix_len == 0u) {
        result = PERF_ERR;
        goto out;
    }
    for (digit = text; digit < (text + prefix_len); digit++) {
        if ((*digit < '0') || (*digit > '9')) {
            result = PERF_ERR;
            goto out;
        }
    }
    start_value = strtoul(text, NULL, 10);
    end_value = start_value;

    if (dash != NULL) {
        if (*(dash + 1) == '\0') {
            result = PERF_ERR;
            goto out;
        }
        if (strchr(dash + 1, '-') != NULL) {
            result = PERF_ERR;
            goto out;
        }
        for (digit = dash + 1; *digit != '\0'; digit++) {
            if ((*digit < '0') || (*digit > '9')) {
                result = PERF_ERR;
                goto out;
            }
        }
        end_value = strtoul(dash + 1, NULL, 10);
        if (end_value < start_value) {
            result = PERF_ERR;
            goto out;
        }
    }

    *range_start = start_value;
    *range_end = end_value;

out:
    return result;
}

/*
 * 功能：解析 CPU 列表文本，如 "0"、"0,1"、"0-3"、"0-1,4,6-7"。
 * 入参 text：逗号分隔的列表，不得为空。
 * 入参 cpus：输出数组；max_cpus 为其可容纳的元素个数。
 * 入参 count：输出解析出的 CPU 个数，不得为空。
 * 返回值：PERF_OK 表示成功；PERF_ERR 表示格式非法、区间反向或超出上限。
 * 备注：区间两端含端点；重复 CPU 视为非法，避免拓扑映射出现歧义。
 */
int perf_cpus_parse(const char *text, int *cpus, uint32_t max_cpus,
                    uint32_t *count)
{
    char buffer[PERF_CPUS_TEXT_MAX];
    char *cursor = NULL;
    char *token_end = NULL;
    unsigned long range_start = 0ul;
    unsigned long range_end = 0ul;
    uint32_t parsed_count = 0u;
    uint32_t existing = 0u;
    size_t text_len = 0;
    int result = PERF_OK;

    if (text == NULL) {
        result = PERF_ERR;
        goto out;
    }
    if (cpus == NULL) {
        result = PERF_ERR;
        goto out;
    }
    if (count == NULL) {
        result = PERF_ERR;
        goto out;
    }
    if (max_cpus == 0u) {
        result = PERF_ERR;
        goto out;
    }

    text_len = strlen(text);
    if ((text_len == 0u) || (text_len >= sizeof(buffer))) {
        result = PERF_ERR;
        goto out;
    }
    (void)memcpy(buffer, text, text_len + 1u); /* 返回值仅为目标指针，无需检查 */

    cursor = buffer;
    while (*cursor != '\0') {
        /* 取下一个逗号分隔的片段，并就地截断。 */
        token_end = strchr(cursor, ',');
        if (token_end != NULL) {
            *token_end = '\0';
        }

        result = perf_cpus_parse_range(cursor, &range_start, &range_end);
        if (result != PERF_OK) {
            goto out;
        }
        for (; range_start <= range_end; range_start++) {
            if (range_start > 65535ul) {
                result = PERF_ERR;
                goto out;
            }
            for (existing = 0u; existing < parsed_count; existing++) {
                if ((unsigned long)cpus[existing] == range_start) {
                    result = PERF_ERR;
                    goto out;
                }
            }
            if (parsed_count >= max_cpus) {
                result = PERF_ERR;
                goto out;
            }
            cpus[parsed_count] = (int)range_start;
            parsed_count++;
        }

        if (token_end == NULL) {
            break;
        }
        cursor = token_end + 1;
        if (*cursor == '\0') {
            result = PERF_ERR;
            goto out;
        }
    }

    if (parsed_count == 0u) {
        result = PERF_ERR;
        goto out;
    }
    *count = parsed_count;

out:
    return result;
}

/*
 * 功能：把当前线程绑定到指定 CPU。
 * 入参 cpu：目标 CPU 编号；PERF_CPU_NONE 表示不做绑定。
 * 返回值：PERF_OK 表示成功或无需绑定；PERF_ERR 表示 sched_setaffinity 失败。
 * 备注：只影响调用线程；失败时打印 errno 便于定位容器 CPU 限制。
 */
int perf_cpu_bind(int cpu)
{
    cpu_set_t set;
    int affinity_status = 0;
    int saved_errno = 0;
    int result = PERF_OK;

    if (cpu == PERF_CPU_NONE) {
        goto out;
    }
    if (cpu < 0) {
        result = PERF_ERR;
        goto out;
    }

    CPU_ZERO(&set);
    CPU_SET((size_t)cpu, &set);
    affinity_status = sched_setaffinity(0, sizeof(set), &set);
    if (affinity_status != 0) {
        saved_errno = errno;
        (void)fprintf(stderr, "perf: sched_setaffinity cpu=%d failed: %s\n",
                      cpu, strerror(saved_errno));
        /* 错误输出失败不改变退出状态 */
        result = PERF_ERR;
    }

out:
    return result;
}

/*
 * 功能：读取当前进程允许使用的 CPU 集合。
 * 入参 cpus：输出数组；max_cpus 为其容量。
 * 入参 count：输出 CPU 个数，不得为空。
 * 返回值：PERF_OK 表示成功；PERF_ERR 表示 sched_getaffinity 失败或集合为空。
 * 备注：结果按 CPU 编号升序排列，默认 --cpus 即取该集合。
 */
int perf_cpus_current(int *cpus, uint32_t max_cpus, uint32_t *count)
{
    cpu_set_t set;
    uint32_t cpu_index = 0u;
    uint32_t found = 0u;
    int affinity_status = 0;
    int saved_errno = 0;
    int result = PERF_OK;

    if (cpus == NULL) {
        result = PERF_ERR;
        goto out;
    }
    if (count == NULL) {
        result = PERF_ERR;
        goto out;
    }
    if (max_cpus == 0u) {
        result = PERF_ERR;
        goto out;
    }

    CPU_ZERO(&set);
    affinity_status = sched_getaffinity(0, sizeof(set), &set);
    if (affinity_status != 0) {
        saved_errno = errno;
        (void)fprintf(stderr, "perf: sched_getaffinity failed: %s\n",
                      strerror(saved_errno));
        /* 错误输出失败不改变退出状态 */
        result = PERF_ERR;
        goto out;
    }

    for (cpu_index = 0u; cpu_index < ((uint32_t)CPU_SETSIZE); cpu_index++) {
        if (CPU_ISSET((size_t)cpu_index, &set) == 0) {
            continue;
        }
        if (found >= max_cpus) {
            result = PERF_ERR;
            goto out;
        }
        cpus[found] = (int)cpu_index;
        found++;
    }

    if (found == 0u) {
        result = PERF_ERR;
        goto out;
    }
    *count = found;

out:
    return result;
}

/*
 * 功能：把 CPU 数组格式化为 "0,1" 形式的文本。
 * 入参 cpus：CPU 数组；count：元素个数。
 * 入参 text：输出缓冲区；text_size 为其字节数。
 * 返回值：PERF_OK 表示成功；PERF_ERR 表示缓冲区不足。
 * 备注：输出失败不改变程序退出状态，调用方按需检查。
 */
int perf_cpus_format(const int *cpus, uint32_t count, char *text,
                     size_t text_size)
{
    size_t used = 0u;
    size_t written = 0u;
    uint32_t cpu_index = 0u;
    int result = PERF_OK;

    if (cpus == NULL) {
        result = PERF_ERR;
        goto out;
    }
    if (text == NULL) {
        result = PERF_ERR;
        goto out;
    }
    if (text_size == 0u) {
        result = PERF_ERR;
        goto out;
    }

    text[0] = '\0';
    for (cpu_index = 0u; cpu_index < count; cpu_index++) {
        written = (size_t)snprintf(text + used, text_size - used, "%s%d",
                                   (cpu_index == 0u) ? "" : ",", cpus[cpu_index]);
        if (written >= (text_size - used)) {
            text[0] = '\0';
            result = PERF_ERR;
            goto out;
        }
        used += written;
    }

out:
    return result;
}

/*
 * 功能：文件栅栏，用于多个 perf 进程之间同步启动窗口。
 * 入参 path：栅栏文件路径，调用方负责在每轮开始前删除旧文件。
 * 入参 tag：本进程写入的标识行，如 "rx0"、"tx1"。
 * 入参 expected：需要集齐的标识行数（订阅者数加发布者数）。
 * 入参 timeout_ms：最长等待毫秒数。
 * 入参 lead_ns：集齐后留给各进程进入测量循环的提前量。
 * 入参 start_ns：输出统一窗口起点（单调时钟纳秒），不得为空。
 * 返回值：PERF_OK 表示已集齐并取得统一起点；PERF_ERR 表示超时、写入或
 *         时钟失败。
 * 备注：所有进程以 O_APPEND 追加一行后轮询行数；集齐后由第一个成功独占
 *       创建 "<path>.start" 的进程算出统一窗口起点写进去，其余进程读取
 *       同一数值。相比固定 sleep，栅栏保证 TX 一定等到全部 RX 注册完成，
 *       避免 plx_shm_reserve 在 active_subscribers==0 时静默丢弃首段包，
 *       同时让所有进程的计时窗口落在同一时刻。
 */
int perf_barrier_sync(const char *path, const char *tag, uint32_t expected,
                      uint32_t timeout_ms, uint64_t lead_ns, uint64_t *start_ns)
{
    char line[128];
    char buffer[4096];
    char start_path[1024];
    char start_text[64];
    uint64_t deadline_ns = 0ull;
    uint64_t now_ns = 0ull;
    uint64_t proposed_ns = 0ull;
    ssize_t written = 0;
    ssize_t read_size = 0;
    int fd = -1;
    int poll_fd = -1;
    int result = PERF_OK;
    uint32_t lines = 0u;
    size_t scan = 0u;
    bool leader = false;

    if ((path == NULL) || (tag == NULL) || (expected == 0u) ||
        (start_ns == NULL)) {
        result = PERF_ERR;
        goto out;
    }
    *start_ns = 0ull;
    now_ns = perf_clock_now_ns();
    if (now_ns == 0ull) {
        result = PERF_ERR;
        goto out;
    }
    deadline_ns = now_ns + ((uint64_t)timeout_ms * 1000000ull);
    written = (ssize_t)snprintf(line, sizeof(line), "%s\n", tag);
    if ((written <= 0) || ((size_t)written >= sizeof(line))) {
        result = PERF_ERR;
        goto out;
    }
    fd = open(path, O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
    if (fd < 0) {
        result = PERF_ERR;
        goto out;
    }
    if (write(fd, line, (size_t)written) != written) {
        result = PERF_ERR;
        goto out;
    }
    (void)close(fd);
    fd = -1;

    /* 阶段一：轮询行数直到集齐；每 1 ms 一次，避免忙等占满 CPU。 */
    for (;;) {
        poll_fd = open(path, O_RDONLY | O_CLOEXEC);
        if (poll_fd < 0) {
            result = PERF_ERR;
            goto out;
        }
        read_size = read(poll_fd, buffer, sizeof(buffer) - 1u);
        (void)close(poll_fd);
        poll_fd = -1;
        if (read_size < 0) {
            result = PERF_ERR;
            goto out;
        }
        buffer[read_size] = '\0';
        lines = 0u;
        scan = 0u;
        while (scan < (size_t)read_size) {
            if (buffer[scan] == '\n') {
                lines++;
            }
            scan++;
        }
        if (lines >= expected) {
            break;
        }
        now_ns = perf_clock_now_ns();
        if ((now_ns == 0ull) || (now_ns >= deadline_ns)) {
            (void)fprintf(stderr,
                          "perf: barrier timeout at %s (need %u entries, "
                          "have %u)\n",
                          path, (unsigned int)expected, (unsigned int)lines);
            /* 错误输出失败不改变同步结果 */
            result = PERF_ERR;
            goto out;
        }
        if (perf_sleep_until_ns(now_ns + 1000000ull) != PERF_OK) {
            result = PERF_ERR;
            goto out;
        }
    }

    /* 阶段二：先到者独占创建派生文件并写入统一起点。 */
    written = (ssize_t)snprintf(start_path, sizeof(start_path), "%s.start", path);
    if ((written <= 0) || ((size_t)written >= sizeof(start_path))) {
        result = PERF_ERR;
        goto out;
    }
    fd = open(start_path, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0644);
    if (fd >= 0) {
        leader = true;
        now_ns = perf_clock_now_ns();
        if (now_ns == 0ull) {
            result = PERF_ERR;
            goto out;
        }
        proposed_ns = now_ns + lead_ns;
        written = (ssize_t)snprintf(start_text, sizeof(start_text),
                                    "%" PRIu64 "\n", proposed_ns);
        if ((written <= 0) || ((size_t)written >= sizeof(start_text))) {
            result = PERF_ERR;
            goto out;
        }
        if (write(fd, start_text, (size_t)written) != written) {
            result = PERF_ERR;
            goto out;
        }
        (void)close(fd);
        fd = -1;
        *start_ns = proposed_ns;
    }

    /* 阶段三：非 leader 轮询派生文件，直到读到合法起点。 */
    while ((leader == false) && (*start_ns == 0ull)) {
        poll_fd = open(start_path, O_RDONLY | O_CLOEXEC);
        if (poll_fd >= 0) {
            read_size = read(poll_fd, start_text, sizeof(start_text) - 1u);
            (void)close(poll_fd);
            poll_fd = -1;
            if (read_size > 0) {
                start_text[read_size] = '\0';
                proposed_ns = strtoull(start_text, NULL, 10);
                if (proposed_ns != 0ull) {
                    *start_ns = proposed_ns;
                    break;
                }
            }
        }
        now_ns = perf_clock_now_ns();
        if ((now_ns == 0ull) || (now_ns >= deadline_ns)) {
            (void)fprintf(stderr,
                          "perf: barrier start timestamp timeout at %s\n",
                          start_path);
            /* 错误输出失败不改变同步结果 */
            result = PERF_ERR;
            goto out;
        }
        if (perf_sleep_until_ns(now_ns + 1000000ull) != PERF_OK) {
            result = PERF_ERR;
            goto out;
        }
    }

out:
    if (fd >= 0) {
        (void)close(fd);
    }
    if (poll_fd >= 0) {
        (void)close(poll_fd);
    }
    return result;
}
