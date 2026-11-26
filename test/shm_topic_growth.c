/*
 * 创建日期: 2026-11-16
 * 功能: 验证 shared memory 后端在 topic 扩容后的重复初始化、大小冲突和实际收发。
 * 历史:
 *   2026-11-16 新增 257/769/1025/1537 topic 边界测试，覆盖动态记录与哈希索引扩容。
 *   2026-11-24 topic 区域大小改为由 shm_protocol.h 布局推导，修复 v3 下
 *              写死 12288 导致的最小区域不足。
 *   2026-11-26 回调改为单一出口，参数异常时统一走 out 段。
 */

#include "lib/shm_protocol.h"

#include <plexus/plexus.h>

#include <errno.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* 最小 topic 区域由 shm_protocol.h 的布局推导：ring 头加最少槽位。
 * 协议改动后该值自动跟随，不再依赖手写的 v2 常量。 */
#define TEST_TOPIC_SIZE \
    ((size_t)(sizeof(plx_shm_ring_t) + \
              ((size_t)PLX_SHM_MIN_SLOTS * sizeof(plx_shm_slot_t))))
/* 只用于验证"不同 max_size 必须被拒绝"，因此必须严格大于最小区域。 */
#define TEST_TOPIC_SIZE_DIFF (TEST_TOPIC_SIZE + 4096u)
#define TEST_PAYLOAD "growth-ok"

_Static_assert(TEST_TOPIC_SIZE_DIFF > TEST_TOPIC_SIZE,
               "conflict size must exceed the layout minimum");

typedef struct test_expect_s {
    const char *topic;
    bool received;
    bool valid;
} test_expect_t;

/*
 * 功能：生成测试 topic 名称。
 * 入参 buffer：输出缓冲区。
 * 入参 size：缓冲区大小。
 * 入参 index：topic 序号。
 * 返回值：成功 PLX_OK，否则 PLX_ERR_INVAL。
 * 备注：topic 必须可用于 shared memory 后端的固定区域申请。
 */
static int test_topic_name(char *buffer, size_t size, size_t index)
{
    int result = PLX_OK;
    int written = 0;

    written = snprintf(buffer, size, "growth/%04zu", index);
    if (written < 0 || (size_t)written >= size) {
        result = PLX_ERR_INVAL;
    }
    return result;
}

/*
 * 功能：回调校验 topic、payload 和长度。
 * 入参 message：本次事件。
 * 入参 user_data：test_expect_t 指针。
 * 返回值：无。
 * 备注：回调内不调用 close、unsubscribe 或递归 poll。
 */
static void test_on_message(plx_msg_t *message, void *user_data)
{
    test_expect_t *expect = user_data;
    size_t expected_len = strlen(TEST_PAYLOAD);
    int topic_compare = -1;
    int payload_compare = -1;

    if (expect == NULL || message == NULL || message->topic == NULL ||
        message->data == NULL) {
        if (expect != NULL) {
            expect->valid = false;
        }
        goto out;
    }
    topic_compare = strcmp(message->topic, expect->topic);
    payload_compare = memcmp(message->data, TEST_PAYLOAD, expected_len);
    if (topic_compare != 0 || payload_compare != 0 ||
        message->len != expected_len) {
        expect->valid = false;
    }
    expect->received = true;

out:
    return;
}

/*
 * 功能：初始化 count 个 topic，并验证重复 init 和不同 max_size。
 * 入参 publisher：发布上下文。
 * 入参 count：topic 数量。
 * 返回值：成功 PLX_OK，否则首个失败错误码。
 * 备注：同一 topic 重复 init 必须成功，不同 max_size 必须返回 INVAL。
 */
static int test_init_topics(plx_ctx_t *publisher, size_t count)
{
    int result = PLX_OK;
    int init_status = PLX_OK;
    size_t index = 0u;
    char topic[32];
    size_t indexes[3];
    size_t selected = 0u;

    for (index = 0u; index < count; index++) {
        result = test_topic_name(topic, sizeof(topic), index);
        if (result != PLX_OK) {
            (void)fprintf(stderr, "topic name failed at %zu\n", index);
            goto out;
        }
        init_status = plx_topic_init(publisher, topic, TEST_TOPIC_SIZE);
        if (init_status != PLX_OK) {
            (void)fprintf(stderr, "init failed at %zu: %d\n", index,
                          init_status);
            result = init_status;
            goto out;
        }
    }

    indexes[0] = 0u;
    indexes[1] = count / 2u;
    indexes[2] = count - 1u;
    for (selected = 0u; selected < 3u; selected++) {
        result = test_topic_name(topic, sizeof(topic), indexes[selected]);
        if (result != PLX_OK) {
            goto out;
        }
        init_status = plx_topic_init(publisher, topic, TEST_TOPIC_SIZE);
        if (init_status != PLX_OK) {
            (void)fprintf(stderr, "repeat init failed at %zu: %d\n",
                          indexes[selected], init_status);
            result = init_status;
            goto out;
        }
        init_status = plx_topic_init(publisher, topic,
                                     TEST_TOPIC_SIZE_DIFF);
        if (init_status != PLX_ERR_INVAL) {
            (void)fprintf(stderr, "size conflict unexpected at %zu: %d\n",
                          indexes[selected], init_status);
            result = PLX_ERR_INVAL;
            goto out;
        }
    }

out:
    return result;
}

/*
 * 功能：在指定 topic 上执行一次实际发布/订阅。
 * 入参 publisher：已经初始化该 topic 的发布上下文。
 * 入参 index：topic 序号。
 * 返回值：成功 PLX_OK，否则错误码。
 * 备注：每个上下文只注册一个订阅，回调内不执行生命周期操作。
 */
static int test_pub_sub(plx_ctx_t *publisher, size_t index)
{
    int result = PLX_OK;
    int init_status = PLX_OK;
    int sub_status = PLX_OK;
    int pub_status = PLX_OK;
    int poll_status = PLX_OK;
    int unsubscribe_status = PLX_OK;
    plx_ctx_t *subscriber = NULL;
    char topic[32];
    test_expect_t expect;

    expect.topic = topic;
    expect.received = false;
    expect.valid = true;
    result = test_topic_name(topic, sizeof(topic), index);
    if (result != PLX_OK) {
        goto out;
    }
    subscriber = plx_open(NULL);
    if (subscriber == NULL) {
        result = PLX_ERR_NOMEM;
        goto out;
    }
    init_status = plx_topic_init(subscriber, topic, TEST_TOPIC_SIZE);
    if (init_status != PLX_OK) {
        (void)fprintf(stderr, "subscriber init failed at %zu: %d\n", index,
                      init_status);
        result = init_status;
        goto out;
    }
    sub_status = plx_subscribe(subscriber, topic, test_on_message, &expect);
    if (sub_status != 1) {
        (void)fprintf(stderr, "subscribe failed at %zu: %d\n", index,
                      sub_status);
        result = sub_status;
        goto out;
    }
    pub_status = plx_pub(publisher, topic, TEST_PAYLOAD,
                         strlen(TEST_PAYLOAD));
    if (pub_status != PLX_OK) {
        (void)fprintf(stderr, "pub failed at %zu: %d\n", index, pub_status);
        result = pub_status;
        goto out;
    }
    poll_status = plx_poll(subscriber, 100);
    if (poll_status != 1 || !expect.received || !expect.valid) {
        (void)fprintf(stderr, "poll failed at %zu: %d received=%d valid=%d\n",
                      index, poll_status, (int)expect.received,
                      (int)expect.valid);
        result = PLX_ERR_PROTO;
        goto out;
    }
    unsubscribe_status = plx_unsubscribe(subscriber, 1);
    if (unsubscribe_status != PLX_OK) {
        (void)fprintf(stderr, "unsubscribe failed at %zu: %d\n", index,
                      unsubscribe_status);
        result = unsubscribe_status;
    }

out:
    if (subscriber != NULL) {
        plx_close(subscriber);
    }
    return result;
}

/*
 * 功能：执行单个 topic 数量的完整测试。
 * 入参 count：topic 数量。
 * 返回值：成功 EXIT_SUCCESS，否则 EXIT_FAILURE。
 * 备注：发布上下文一次性初始化全部 topic，再对首、中、尾 topic 做实际收发。
 */
static int test_run(size_t count)
{
    int result = PLX_OK;
    int status = PLX_OK;
    plx_ctx_t *publisher = NULL;
    size_t indexes[3];
    size_t selected = 0u;

    publisher = plx_open(NULL);
    if (publisher == NULL) {
        (void)fprintf(stderr, "plx_open failed\n");
        result = PLX_ERR_NOMEM;
        goto out;
    }
    result = test_init_topics(publisher, count);
    if (result != PLX_OK) {
        goto out;
    }
    indexes[0] = 0u;
    indexes[1] = count / 2u;
    indexes[2] = count - 1u;
    for (selected = 0u; selected < 3u; selected++) {
        status = test_pub_sub(publisher, indexes[selected]);
        if (status != PLX_OK) {
            result = status;
            goto out;
        }
    }
    (void)printf("N=%zu init=ok repeat=ok diff_size=ok pubsub=3\n", count);

out:
    if (publisher != NULL) {
        plx_close(publisher);
    }
    return result == PLX_OK ? EXIT_SUCCESS : EXIT_FAILURE;
}

/*
 * 功能：测试入口。
 * 入参 argc：参数数量，必须为 2。
 * 入参 argv：argv[1] 为 topic 数量。
 * 返回值：成功 EXIT_SUCCESS，失败 EXIT_FAILURE。
 * 备注：只接受 257/769/1025/1537 等正整数；由脚本按边界值调用。
 */
int main(int argc, char **argv)
{
    int result = EXIT_FAILURE;
    int run_status = EXIT_FAILURE;
    unsigned long parsed = 0u;
    char *end = NULL;
    size_t count = 0u;

    if (argc != 2 || argv == NULL || argv[1] == NULL) {
        (void)fprintf(stderr, "usage: %s <topic-count>\n", argv[0]);
        goto out;
    }
    errno = 0;
    parsed = strtoul(argv[1], &end, 10);
    if (errno != 0 || end == argv[1] || *end != '\0' || parsed == 0u) {
        (void)fprintf(stderr, "invalid topic count: %s\n", argv[1]);
        goto out;
    }
    count = (size_t)parsed;
    if ((unsigned long)count != parsed) {
        (void)fprintf(stderr, "topic count out of range: %s\n", argv[1]);
        goto out;
    }
    run_status = test_run(count);
    if (run_status == EXIT_SUCCESS) {
        result = EXIT_SUCCESS;
    }

out:
    return result;
}
