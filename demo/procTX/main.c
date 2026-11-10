/*
 * 创建日期: 2026-11-09
 * 功能: 发布端 demo，向 demo.basic 发布五字节 payload。
 * 历史:
 *   2026-11-10 按 doc/coding-standards.md 统一单一出口和返回值检查。
 */

#include <plexus/plexus.h>

#include <stdint.h>
#include <stdio.h>

#define DEMO_TOPIC "demo.basic"

/*
 * 功能：发布端 demo 入口，向 demo.basic 发送固定 payload。
 * 入参：无。
 * 返回值：0 表示发布成功；1 表示上下文创建或发布失败。
 * 备注：不启动 daemon，不申请消息对象。
 */
int main(void)
{
    static const uint8_t payload[] = {'h', 'e', 'l', 'l', 'o'};
    plx_ctx_t *plx = NULL;
    int pub_status = PLX_OK;
    int result = 0;

    /* 发布端只创建 lib 上下文，不向 plexusd 注册，也不经过数据中转。 */
    plx = plx_open(NULL);
    if (plx == NULL) {
        (void)fprintf(stderr, "procTX: plx_open failed\n");
        /* 错误输出失败不改变退出状态 */
        result = 1;
        goto out;
    }

    /* plx_pub 一步发送原始字节；本例不申请、不借用任何消息对象。 */
    pub_status = plx_pub(plx, DEMO_TOPIC, payload, sizeof(payload));
    if (pub_status != PLX_OK) {
        (void)fprintf(stderr, "procTX: plx_pub failed: %d\n", pub_status);
        /* 错误输出失败不改变退出状态 */
        result = 1;
        goto out;
    }
    (void)printf("procTX: topic=%s, published=%zu bytes\n",
                 DEMO_TOPIC, sizeof(payload));
    /* 输出失败不影响已经完成的发布结果 */

out:
    /* close 只释放 lib 上下文，不需要从 daemon 注销。 */
    if (plx != NULL) {
        plx_close(plx);
        plx = NULL;
    }
    return result;
}
