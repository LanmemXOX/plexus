#include <plexus/plexus.h>

#include <stdio.h>

#define DEMO_TOPIC "demo.basic"

int main(void)
{
    static const unsigned char payload[] = {'h', 'e', 'l', 'l', 'o'};
    plx_ctx_t *plx;
    int status;

    /* 发布端只创建 lib 上下文，不向 plexusd 注册，也不经过数据中转。 */
    plx = plx_open(NULL);
    if (plx == NULL) {
        fprintf(stderr, "procTX: plx_open failed\n");
        return 1;
    }

    /* plx_pub 一步发送原始字节；本例不申请、不借用任何消息对象。 */
    status = plx_pub(plx, DEMO_TOPIC, payload, sizeof(payload));
    if (status != PLX_OK) {
        fprintf(stderr, "procTX: plx_pub failed: %d\n", status);
        plx_close(plx);
        return 1;
    }
    printf("procTX: topic=%s, published=%zu bytes\n",
           DEMO_TOPIC, sizeof(payload));

    /* close 只释放 lib 上下文，不需要从 daemon 注销。 */
    plx_close(plx);
    return 0;
}
