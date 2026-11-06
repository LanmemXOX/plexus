#ifndef PLEXUS_PLEXUS_H
#define PLEXUS_PLEXUS_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* 本版本只验证最小直接收发路径，不冻结正式 ABI。 */
#define PLX_MAX_TOPIC 64u
#define PLX_MAX_PAYLOAD 4096u

typedef struct plx_ctx plx_ctx_t;
typedef int plx_sub_id_t;

/* 当前允许传入 NULL；保留 size 仅为后续扩展配置时识别版本。 */
typedef struct plx_config {
    uint32_t size;
} plx_config_t;

/* 三个字段的生命周期都只覆盖本次回调，回调返回后不得继续持有。 */
typedef struct plx_msg {
    const char *topic;
    const void *data;
    size_t len;
} plx_msg_t;

typedef void (*plx_cb_t)(plx_msg_t *m, void *ud);

enum {
    PLX_OK = 0,
    PLX_ERR_INVAL = -1,
    PLX_ERR_NOMEM = -2,
    PLX_ERR_NOTFOUND = -5,
    PLX_ERR_LIMIT = -7,
    PLX_ERR_PROTO = -9,
    PLX_ERR_IO = -12
};

/* 创建独立上下文；本版本每个上下文最多保留一个订阅。 */
plx_ctx_t *plx_open(const plx_config_t *cfg);
void plx_close(plx_ctx_t *plx);

/* 一步发布原始字节；没有订阅者时仍返回 PLX_OK。 */
int plx_pub(plx_ctx_t *plx, const char *topic, const void *data, size_t len);

/* topic 使用普通字符串全等匹配；回调只在调用 plx_poll 的线程中执行。 */
plx_sub_id_t plx_subscribe(plx_ctx_t *plx, const char *pattern,
                           plx_cb_t cb, void *ud);
int plx_unsubscribe(plx_ctx_t *plx, plx_sub_id_t id);

/* 最多处理一个本机事件，返回 1；超时返回 0；失败返回负数。 */
int plx_poll(plx_ctx_t *plx, int timeout_ms);

#ifdef __cplusplus
}
#endif

#endif
