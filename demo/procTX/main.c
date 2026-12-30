/*
 * 创建日期: 2026-11-09
 * 功能: 发布端 demo，向两个 topic 发布固定 payload。
 * 历史:
 *   2026-11-10 按 doc/coding-standards.md 统一单一出口和返回值检查。
 *   2026-12-03 增加第二个 topic，用于验证单上下文多订阅。
 *   2026-12-28 按新版 doc/coding-standards.md 移除标准库函数多余 (void) 并统一编码。
 */

#include <plexus/plexus.h>

#include <stdint.h>
#include <stdio.h>

#define DEMO_TOPIC_BASIC "demo.basic"
#define DEMO_TOPIC_SECOND "demo.second"
#define DEMO_TOPIC_SIZE (64u * 1024u)

struct demo_publish_s {
    const char *topic;
    const uint8_t *payload;
    size_t len;
};

/*
 * 功能：发布端 demo 入口，向两个 topic 发送固定 payload。
 * 入参：无。
 * 返回值：0 表示发布成功；1 表示上下文创建、初始化或发布失败。
 * 备注：通过 plx_topic_init 申请固定区域；消息数据不经过 daemon。
 */
int main(void)
{
    static const uint8_t basic_payload[] = {'h', 'e', 'l', 'l', 'o'};
    static const uint8_t second_payload[] = {'w', 'o', 'r', 'l', 'd'};
    static const struct demo_publish_s publishes[] = {
        {DEMO_TOPIC_BASIC, basic_payload, sizeof(basic_payload)},
        {DEMO_TOPIC_SECOND, second_payload, sizeof(second_payload)}
    };
    plx_ctx_t *plx = NULL;
    size_t index = 0u;
    int init_status = PLX_OK;
    int pub_status = PLX_OK;
    int result = 0;

    /* 创建上下文后才向 daemon 申请 topic；不在 open 中隐式分配内存。 */
    plx = plx_open(NULL);
    if (plx == NULL) {
        fprintf(stderr, "procTX: plx_open failed\n");
        /* 错误输出失败不改变退出状态 */
        result = 1;
        goto out;
    }

    for (index = 0u; index < sizeof(publishes) / sizeof(publishes[0]); index++) {
        init_status = plx_topic_init(plx, publishes[index].topic,
                                     DEMO_TOPIC_SIZE);
        if (init_status != PLX_OK) {
            fprintf(stderr, "procTX: plx_topic_init failed for %s: %d\n",
                          publishes[index].topic, init_status);
            /* 错误输出失败不改变退出状态 */
            result = 1;
            goto out;
        }
    }

    for (index = 0u; index < sizeof(publishes) / sizeof(publishes[0]); index++) {
        pub_status = plx_pub(plx, publishes[index].topic,
                             publishes[index].payload, publishes[index].len);
        if (pub_status != PLX_OK) {
            fprintf(stderr, "procTX: plx_pub failed for %s: %d\n",
                          publishes[index].topic, pub_status);
            /* 错误输出失败不改变退出状态 */
            result = 1;
            goto out;
        }
        printf("procTX: topic=%s, published=%zu bytes\n",
                     publishes[index].topic, publishes[index].len);
        /* 输出失败不影响已经完成的发布结果 */
    }

out:
    /* close 释放本地映射；全局 topic 区域由 daemon 统一管理。 */
    if (plx != NULL) {
        plx_close(plx);
        plx = NULL;
    }
    return result;
}
