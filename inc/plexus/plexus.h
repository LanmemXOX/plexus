/*
 * 创建日期: 2026-11-09
 * 功能: Plexus 最小公共 C API 声明。
 * 历史:
 *   2026-11-10 按 doc/coding-standards.md 统一头文件保护、类型标签和接口注释。
 */

#ifndef PLEXUS_PLEXUS_H_
#define PLEXUS_PLEXUS_H_

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* 本版本只验证最小直接收发路径，不冻结正式 ABI。 */
#define PLX_MAX_TOPIC 64u
#define PLX_MAX_PAYLOAD 4096u

typedef struct plx_ctx_s plx_ctx_t;
typedef int plx_sub_id_t;

/* 当前允许传入 NULL；保留 size 仅为后续扩展配置时识别版本。 */
typedef struct plx_config_s {
    uint32_t size;
} plx_config_t;

/* 三个字段的生命周期都只覆盖本次回调，回调返回后不得继续持有。 */
typedef struct plx_msg_s {
    const char *topic;
    const void *data;
    size_t len;
} plx_msg_t;

typedef void (*plx_cb_t)(plx_msg_t *msg, void *user_data);

enum {
    PLX_OK = 0,
    PLX_ERR_INVAL = -1,
    PLX_ERR_NOMEM = -2,
    PLX_ERR_NOTFOUND = -5,
    PLX_ERR_LIMIT = -7,
    PLX_ERR_PROTO = -9,
    PLX_ERR_IO = -12
};

/*
 * 创建独立上下文。
 * 参数: cfg 为 NULL 时使用默认配置；非 NULL 时 size 必须等于 sizeof(plx_config_t)。
 * 返回: 成功返回上下文指针，失败返回 NULL。
 */
plx_ctx_t *plx_open(const plx_config_t *cfg);

/*
 * 释放上下文。
 * 参数: plx 可以为 NULL；非 NULL 时若仍有订阅会先尝试退订。
 * 返回: 无。
 */
void plx_close(plx_ctx_t *plx);

/*
 * 一步发布原始字节。
 * 参数: plx 非空；topic 长度 1..64；len 不超过 PLX_MAX_PAYLOAD；
 *       data 仅在 len 为 0 时可为 NULL。
 * 返回: PLX_OK 表示发送路径完成；没有订阅者时仍返回 PLX_OK；
 *       参数或发送路径失败返回负数。
 */
int plx_pub(plx_ctx_t *plx, const char *topic, const void *data, size_t len);

/*
 * 为上下文注册一个订阅。
 * 参数: plx 非空；pattern 为 1..64 字节的完整 topic 字符串；cb 非空；ud 原样传给回调。
 * 返回: 成功返回正数订阅 ID（当前恒为 1），失败返回负数错误码。
 */
plx_sub_id_t plx_subscribe(plx_ctx_t *plx, const char *pattern,
                           plx_cb_t cb, void *ud);

/*
 * 取消订阅并清理本机端点。
 * 参数: plx 可以为 NULL（此时返回 PLX_ERR_NOTFOUND）；id 必须为 plx_subscribe 返回的订阅 ID。
 * 返回: 成功返回 PLX_OK；ID 无效或当前无订阅返回 PLX_ERR_NOTFOUND；清理失败返回
 *       PLX_ERR_IO。
 */
int plx_unsubscribe(plx_ctx_t *plx, plx_sub_id_t id);

/*
 * 等待并处理一个本机事件。
 * 参数: plx 非空且已有订阅；timeout_ms 大于 0 表示等待毫秒数，
 *       0 表示立即检查，-1 表示持续等待。
 * 返回: 处理到一个事件返回 1；超时返回 0；失败返回明确的 PLX_ERR_* 负数错误码。
 */
int plx_poll(plx_ctx_t *plx, int timeout_ms);

#ifdef __cplusplus
}
#endif

#endif /* PLEXUS_PLEXUS_H_ */
