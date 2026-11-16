/*
 * 创建日期: 2026-11-09
 * 功能: 订阅端 demo，订阅 demo.basic 并校验收到的 payload。
 * 历史:
 *   2026-11-10 按 doc/coding-standards.md 统一类型标签、单一出口和返回值检查。
 */

#include <plexus/plexus.h>

#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>

#define DEMO_TOPIC "demo.basic"
#define DEMO_TOPIC_SIZE (64u * 1024u)

struct demo_state_s {
    bool done;
    bool valid;
};

/* 本函数由 plx_poll 同步触发，不是独立的接收线程，也没有 plx_receive。 */
static void demo_handle_message(plx_msg_t *message, void *user_data)
{
    static const uint8_t expected[] = {'h', 'e', 'l', 'l', 'o'};
    struct demo_state_s *state = NULL;
    bool topic_ok = false;
    bool len_ok = false;
    bool data_ok = false;
    int topic_cmp = 0;
    int data_cmp = 0;

    state = user_data;
    if (state == NULL) {
        goto out;
    }
    if (message == NULL) {
        goto out;
    }
    if (message->topic == NULL) {
        goto out;
    }

    /* 校验完整 topic、长度和原始字节，防止只验证“有事件”而未验证内容。 */
    topic_cmp = strcmp(message->topic, DEMO_TOPIC);
    if (topic_cmp == 0) {
        topic_ok = true;
    }
    if (message->len == sizeof(expected)) {
        len_ok = true;
    }
    if (len_ok == true) {
        if (message->data != NULL) {
            data_cmp = memcmp(message->data, expected, sizeof(expected));
            if (data_cmp == 0) {
                data_ok = true;
            }
        }
    }

    if ((topic_ok == true) && (len_ok == true) && (data_ok == true)) {
        state->valid = true;
    } else {
        state->valid = false;
    }
    state->done = true;
    (void)printf("procRX: topic=%s, received=%zu bytes, valid=%s\n",
                 message->topic, message->len, state->valid ? "yes" : "no");
    /* 输出失败不影响消息校验结果 */
out:
    return;
}

/*
 * 功能：订阅端 demo 入口，订阅 demo.basic 并等待校验一条消息。
 * 入参：无。
 * 返回值：0 表示收到并校验通过；1 表示超时、错误或校验失败。
 * 备注：回调在 plx_poll 的调用线程内同步执行。
 */
int main(void)
{
    struct demo_state_s state;
    plx_ctx_t *plx = NULL;
    plx_sub_id_t subscription = 0;
    int init_status = PLX_OK;
    bool subscribed = false;
    bool failed = false;
    int poll_status = 0;
    int unsubscribe_status = 0;
    int result = 0;

    /* 结构体先整体清零，确保回调读取前没有未初始化字段。 */
    (void)memset(&state, 0, sizeof(state)); /* 返回值仅为目标指针，无需检查 */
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

    /* 与 TX 使用相同固定大小，由先发起初始化的进程向 daemon 申请区域。 */
    init_status = plx_topic_init(plx, DEMO_TOPIC, DEMO_TOPIC_SIZE);
    if (init_status != PLX_OK) {
        (void)fprintf(stderr, "procRX: plx_topic_init failed: %d\n", init_status);
        result = 1;
        goto out;
    }

    /* 订阅只登记到已初始化的共享 ring；topic 仍按完整字符串全等匹配。 */
    subscription = plx_subscribe(plx, DEMO_TOPIC, demo_handle_message, &state);
    if (subscription < 0) {
        (void)fprintf(stderr, "procRX: plx_subscribe failed: %d\n", subscription);
        /* 错误输出失败不改变退出状态 */
        result = 1;
        goto out;
    }
    subscribed = true;
    (void)printf("procRX: subscribed to %s\n", DEMO_TOPIC);
    /* 输出失败不影响订阅状态 */

    /* epoll 驱动等待在 lib 内完成；回调由当前线程在 plx_poll 中执行。 */
    while (state.done != true) {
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
    /* 正常或异常退出都取消订阅，移除本机端点，然后释放上下文。 */
    if (plx != NULL) {
        if (subscribed == true) {
            unsubscribe_status = plx_unsubscribe(plx, subscription);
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
    if ((failed == true) || (state.done != true) || (state.valid != true)) {
        result = 1;
    }
    return result;
}
