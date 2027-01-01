/*
 * 创建日期: 2026-11-09
 * 功能: 订阅端 demo，在单个上下文中订阅两个 topic 并校验 payload。
 * 历史:
 *   2026-11-10 按 doc/coding-standards.md 统一类型标签、单一出口和返回值检查。
 *   2026-11-26 布尔判断改为直接写法，退出条件更易读。
 *   2026-12-03 改为单上下文多订阅，同时校验 demo.basic 和 demo.second。
 *   2026-12-28 按新版 doc/coding-standards.md 清理多余 (void)、过时注释并统一编码。
 */

#include <plexus/plexus.h>

#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>

#define DEMO_TOPIC_BASIC "demo.basic"
#define DEMO_TOPIC_SECOND "demo.second"
#define DEMO_SUBSCRIPTION_COUNT 2u

struct demo_expect_s {
    plx_ctx_t *ctx;
    size_t *remaining;
    const char *topic;
    const uint8_t *payload;
    size_t payload_len;
    bool done;
    bool valid;
};

/* 收齐两条后结束，回调在 plx_run 的调用线程上执行。 */
static void demo_handle_message(plx_msg_t *message, void *user_data)
{
    struct demo_expect_s *expect = user_data;
    if (expect->done) {
        return;
    }
    expect->valid = strcmp(message->topic, expect->topic) == 0 &&
                    message->len == expect->payload_len &&
                    memcmp(message->data, expect->payload, expect->payload_len) == 0;
    expect->done = true;
    printf("procRX: topic=%s, received=%zu bytes, valid=%s\n",
           message->topic, message->len, expect->valid ? "yes" : "no");
    if (--*expect->remaining == 0u) {
        plx_stop(expect->ctx);
    }
}

static void demo_timeout(plx_ctx_t *ctx, void *user_data)
{
    (void)user_data;
    fprintf(stderr, "procRX: receive timeout\n");
    plx_stop(ctx);
}

/*
 * 功能：订阅端 demo 入口，在单个上下文中订阅两个 topic 并等待校验。
 * 入参：无。
 * 返回值：0 表示两个 topic 都收到并校验通过；1 表示超时、错误或校验失败。
 * 备注：回调在 plx_run 的调用线程内同步执行。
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
    size_t remaining = DEMO_SUBSCRIPTION_COUNT;
    int unsubscribe_status = 0;
    int result = 0;

    memset(expects, 0, sizeof(expects));
    memset(subscriptions, 0, sizeof(subscriptions));
    expects[0].topic = DEMO_TOPIC_BASIC;
    expects[0].payload = basic_payload;
    expects[0].payload_len = sizeof(basic_payload);
    expects[0].valid = true;
    expects[1].topic = DEMO_TOPIC_SECOND;
    expects[1].payload = second_payload;
    expects[1].payload_len = sizeof(second_payload);
    expects[1].valid = true;

    /* 行缓冲让 run_demo.sh 能在进程继续等待时观察到订阅已就绪。 */
    (void)setvbuf(stdout, NULL, _IOLBF, 0); /* 行缓冲失败不影响收包逻辑。 */
    /* 行缓冲设置失败不阻断演示 */

    /* RX 直接登记精确名称，由发布者决定区域大小。 */
    plx = plx_open(NULL);
    if (plx == NULL) {
        fprintf(stderr, "procRX: plx_open failed\n");
        /* 错误输出失败不改变退出状态 */
        result = 1;
        goto out;
    }

    for (index = 0u; index < DEMO_SUBSCRIPTION_COUNT; index++) {
        expects[index].ctx = plx;
        expects[index].remaining = &remaining;
        subscriptions[index] = plx_sub(plx, expects[index].topic, demo_handle_message,
                                       &expects[index]);
        if (subscriptions[index] < 0) {
            fprintf(stderr, "procRX: plx_sub failed for %s: %d\n",
                          expects[index].topic, subscriptions[index]);
            /* 错误输出失败不改变退出状态 */
            result = 1;
            goto out;
        }
        ready++;
    }
    printf("procRX: subscribed to %s, %s\n",
                 DEMO_TOPIC_BASIC, DEMO_TOPIC_SECOND);
    /* 输出失败不影响订阅状态 */

    if (plx_delay(plx, 3000, demo_timeout, NULL) < 0 || plx_run(plx) != PLX_OK) {
        fprintf(stderr, "procRX: event loop failed\n");
        failed = true;
    }

out:
    /* 正常或异常退出都取消订阅，释放本地订阅绑定，然后释放上下文。 */
    if (plx != NULL) {
        for (index = 0u; index < ready; index++) {
            unsubscribe_status = plx_unsubscribe(plx, subscriptions[index]);
            if (unsubscribe_status != PLX_OK) {
                fprintf(stderr, "procRX: plx_unsubscribe failed: %d\n",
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
