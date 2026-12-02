/*
 * 创建日期: 2026-11-09
 * 功能: 订阅端 demo，在单个上下文中订阅两个 topic 并校验 payload。
 * 历史:
 *   2026-11-10 按 doc/coding-standards.md 统一类型标签、单一出口和返回值检查。
 *   2026-11-26 布尔判断改为直接写法，退出条件更易读。
 *   2026-12-03 改为单上下文多订阅，同时校验 demo.basic 和 demo.second。
 */

#include <plexus/plexus.h>

#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>

#define DEMO_TOPIC_BASIC "demo.basic"
#define DEMO_TOPIC_SECOND "demo.second"
#define DEMO_TOPIC_SIZE (64u * 1024u)
#define DEMO_SUBSCRIPTION_COUNT 2u

struct demo_expect_s {
    const char *topic;
    const uint8_t *payload;
    size_t payload_len;
    bool done;
    bool valid;
};

/* 本函数由 plx_poll 同步触发，不是独立的接收线程，也没有 plx_receive。 */
static void demo_handle_message(plx_msg_t *message, void *user_data)
{
    struct demo_expect_s *expect = NULL;
    bool topic_ok = false;
    bool len_ok = false;
    bool data_ok = false;
    int topic_cmp = 0;
    int data_cmp = 0;

    expect = user_data;
    if (expect == NULL || message == NULL || message->topic == NULL) {
        if (expect != NULL) {
            expect->valid = false;
            expect->done = true;
        }
        goto out;
    }

    /* 校验完整 topic、长度和原始字节，防止只验证“有事件”而未验证内容。 */
    topic_cmp = strcmp(message->topic, expect->topic);
    if (topic_cmp == 0) {
        topic_ok = true;
    }
    if (message->len == expect->payload_len) {
        len_ok = true;
    }
    if (len_ok == true && message->data != NULL) {
        data_cmp = memcmp(message->data, expect->payload, expect->payload_len);
        if (data_cmp == 0) {
            data_ok = true;
        }
    }

    if ((topic_ok == true) && (len_ok == true) && (data_ok == true)) {
        expect->valid = true;
    } else {
        expect->valid = false;
    }
    expect->done = true;
    (void)printf("procRX: topic=%s, received=%zu bytes, valid=%s\n",
                 message->topic, message->len, expect->valid ? "yes" : "no");
    /* 输出失败不影响消息校验结果 */
out:
    return;
}

/*
 * 功能：订阅端 demo 入口，在单个上下文中订阅两个 topic 并等待校验。
 * 入参：无。
 * 返回值：0 表示两个 topic 都收到并校验通过；1 表示超时、错误或校验失败。
 * 备注：回调在 plx_poll 的调用线程内同步执行。
 */
int main(void)
{
    static const uint8_t basic_payload[] = {'h', 'e', 'l', 'l', 'o'};
    static const uint8_t second_payload[] = {'w', 'o', 'r', 'l', 'd'};
    struct demo_expect_s expects[DEMO_SUBSCRIPTION_COUNT];
    plx_sub_id_t subscriptions[DEMO_SUBSCRIPTION_COUNT];
    plx_ctx_t *plx = NULL;
    size_t index = 0u;
    size_t ready = 0u;
    bool failed = false;
    int init_status = PLX_OK;
    int poll_status = 0;
    int unsubscribe_status = 0;
    int result = 0;

    (void)memset(expects, 0, sizeof(expects)); /* 返回值仅为目标地址。 */
    (void)memset(subscriptions, 0, sizeof(subscriptions)); /* 返回值仅为目标地址。 */
    expects[0].topic = DEMO_TOPIC_BASIC;
    expects[0].payload = basic_payload;
    expects[0].payload_len = sizeof(basic_payload);
    expects[0].valid = true;
    expects[1].topic = DEMO_TOPIC_SECOND;
    expects[1].payload = second_payload;
    expects[1].payload_len = sizeof(second_payload);
    expects[1].valid = true;

    /* 行缓冲让 run_demo.sh 能在进程继续等待时观察到订阅已就绪。 */
    (void)setvbuf(stdout, NULL, _IOLBF, 0);
    /* 行缓冲设置失败不阻断演示 */

    /* RX 同样只创建 lib 上下文，不启动 daemon，也不发送注册报文。 */
    plx = plx_open(NULL);
    if (plx == NULL) {
        (void)fprintf(stderr, "procRX: plx_open failed\n");
        /* 错误输出失败不改变退出状态 */
        result = 1;
        goto out;
    }

    for (index = 0u; index < DEMO_SUBSCRIPTION_COUNT; index++) {
        init_status = plx_topic_init(plx, expects[index].topic, DEMO_TOPIC_SIZE);
        if (init_status != PLX_OK) {
            (void)fprintf(stderr, "procRX: plx_topic_init failed for %s: %d\n",
                          expects[index].topic, init_status);
            /* 错误输出失败不改变退出状态 */
            result = 1;
            goto out;
        }
    }

    for (index = 0u; index < DEMO_SUBSCRIPTION_COUNT; index++) {
        subscriptions[index] = plx_subscribe(plx, expects[index].topic,
                                             demo_handle_message,
                                             &expects[index]);
        if (subscriptions[index] < 0) {
            (void)fprintf(stderr, "procRX: plx_subscribe failed for %s: %d\n",
                          expects[index].topic, subscriptions[index]);
            /* 错误输出失败不改变退出状态 */
            result = 1;
            goto out;
        }
        ready++;
    }
    (void)printf("procRX: subscribed to %s, %s\n",
                 DEMO_TOPIC_BASIC, DEMO_TOPIC_SECOND);
    /* 输出失败不影响订阅状态 */

    /* futex 等待在 lib 内完成；回调由当前线程在 plx_poll 中执行。 */
    while ((expects[0].done == false) || (expects[1].done == false)) {
        poll_status = plx_poll(plx, 3000);
        if (poll_status < 0) {
            (void)fprintf(stderr, "procRX: plx_poll failed: %d\n", poll_status);
            /* 错误输出失败不改变退出状态 */
            failed = true;
            break;
        }
        if (poll_status == 0) {
            (void)fprintf(stderr, "procRX: receive timeout\n");
            /* 错误输出失败不改变退出状态 */
            failed = true;
            break;
        }
    }

out:
    /* 正常或异常退出都取消订阅，移除本机订阅槽，然后释放上下文。 */
    if (plx != NULL) {
        for (index = 0u; index < ready; index++) {
            unsubscribe_status = plx_unsubscribe(plx, subscriptions[index]);
            if (unsubscribe_status != PLX_OK) {
                (void)fprintf(stderr, "procRX: plx_unsubscribe failed: %d\n",
                              unsubscribe_status);
                /* 错误输出失败不改变退出状态 */
                failed = true;
            }
        }
        plx_close(plx);
        plx = NULL;
    }
    if (failed || !expects[0].done || !expects[1].done ||
        !expects[0].valid || !expects[1].valid) {
        result = 1;
    }
    return result;
}
