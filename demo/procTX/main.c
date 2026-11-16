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
#define DEMO_TOPIC_SIZE (64u * 1024u)

/*
 * 功能：发布端 demo 入口，向 demo.basic 发送固定 payload。
 * 入参：无。
 * 返回值：0 表示发布成功；1 表示上下文创建或发布失败。
 * 备注：通过 plx_topic_init 申请固定区域；消息数据不经过 daemon。
 */
int main(void)
{
    static const uint8_t payload[] = {'h', 'e', 'l', 'l', 'o'};
    plx_ctx_t *plx = NULL;
    int init_status = PLX_OK;
    int pub_status = PLX_OK;
    int result = 0;

    /* 创建上下文后才向 daemon 申请 topic；不在 open 中隐式分配内存。 */
    plx = plx_open(NULL);
    if (plx == NULL) {
        (void)fprintf(stderr, "procTX: plx_open failed\n");
        /* 错误输出失败不改变退出状态 */
        result = 1;
        goto out;
    }

    /* shared memory 后端由 daemon 首次按页分配 64 KiB，之后不再扩容。 */
    init_status = plx_topic_init(plx, DEMO_TOPIC, DEMO_TOPIC_SIZE);
    if (init_status != PLX_OK) {
        (void)fprintf(stderr, "procTX: plx_topic_init failed: %d\n", init_status);
        result = 1;
        goto out;
    }

    /* 初始化后，plx_pub 只写 daemon 分配的 topic ring，不经过数据中转。 */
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
    /* close 释放本地映射；全局 topic 区域由 daemon 统一管理。 */
    if (plx != NULL) {
        plx_close(plx);
        plx = NULL;
    }
    return result;
}
