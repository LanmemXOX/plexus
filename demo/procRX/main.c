#include <plexus/plexus.h>

#include <stdio.h>
#include <string.h>

#define DEMO_TOPIC "demo.basic"

struct demo_state {
    int done;
    int valid;
};

/* 本函数由 plx_poll 同步触发，不是独立的接收线程，也没有 plx_receive。 */
static void on_message(plx_msg_t *message, void *user_data)
{
    static const unsigned char expected[] = {'h', 'e', 'l', 'l', 'o'};
    struct demo_state *state = user_data;

    /* 校验完整 topic、长度和原始字节，防止只验证“有事件”而未验证内容。 */
    state->valid = strcmp(message->topic, DEMO_TOPIC) == 0 &&
                   message->len == sizeof(expected) &&
                   memcmp(message->data, expected, sizeof(expected)) == 0;
    state->done = 1;
    printf("procRX: topic=%s, received=%zu bytes, valid=%s\n",
           message->topic, message->len, state->valid ? "yes" : "no");
}

int main(void)
{
    struct demo_state state = {0, 0};
    plx_ctx_t *plx;
    plx_sub_id_t subscription;
    int status = PLX_OK;

    /* 行缓冲让 run_demo.sh 能在进程继续等待时观察到订阅已就绪。 */
    (void)setvbuf(stdout, NULL, _IOLBF, 0);

    /* RX 同样只创建 lib 上下文，不启动 daemon，也不发送注册报文。 */
    plx = plx_open(NULL);
    if (plx == NULL) {
        fprintf(stderr, "procRX: plx_open failed\n");
        return 1;
    }

    /* 订阅时直接给出回调和用户状态；本版本 topic 只做完整字符串全等匹配。 */
    subscription = plx_subscribe(plx, DEMO_TOPIC, on_message, &state);
    if (subscription < 0) {
        fprintf(stderr, "procRX: plx_subscribe failed: %d\n", subscription);
        plx_close(plx);
        return 1;
    }
    printf("procRX: subscribed to %s\n", DEMO_TOPIC);

    /* epoll 驱动等待在 lib 内完成；回调由当前线程在 plx_poll 中执行。 */
    while (!state.done) {
        status = plx_poll(plx, 3000);
        if (status < 0) {
            fprintf(stderr, "procRX: plx_poll failed: %d\n", status);
            break;
        }
        if (status == 0) {
            fprintf(stderr, "procRX: receive timeout\n");
            break;
        }
    }

    /* 正常或异常退出都取消订阅，移除本机端点，然后释放上下文。 */
    {
        int unsubscribe_status = plx_unsubscribe(plx, subscription);
        if (unsubscribe_status != PLX_OK) {
            fprintf(stderr, "procRX: plx_unsubscribe failed: %d\n",
                    unsubscribe_status);
            status = unsubscribe_status;
        }
    }
    plx_close(plx);
    return status == PLX_OK && state.done && state.valid ? 0 : 1;
}
