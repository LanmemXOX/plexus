/*
 * 文件：internal.h
 * 创建日期：2026-11-06
 * 功能：公共 API 层与编译期后端之间的最小内部契约。
 * 历史：2026-11-12 将 socket 类型和端点缓存完整移入 epoll 后端。
 */
#ifndef PLEXUS_INTERNAL_H
#define PLEXUS_INTERNAL_H

#include "backend_config.h"
#include "plexus/plexus.h"

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#define PLX_FRAME_SIZE (1u + PLX_MAX_TOPIC + PLX_MAX_PAYLOAD)
#define PLX_POLL_BATCH 32u

struct plx_ctx_s {
    void *backend_state;
    bool subscribed;
    char topic[PLX_MAX_TOPIC + 1u];
    plx_cb_t callback;
    void *user_data;
};

/*
 * 功能：计算稳定的 FNV-1a 64 位 topic 哈希。
 * 入参 topic：已经校验的非空字符串。
 * 返回值：用于本机资源命名的 64 位哈希。
 * 备注：两个后端共用算法，但不以哈希代替接收侧的精确字符串匹配。
 */
uint64_t plx_internal_topic_hash(const char *topic);

/*
 * 功能：校验 topic 非空且长度不超过 PLX_MAX_TOPIC。
 * 入参 topic：待校验字符串，允许为空指针。
 * 出参 topic_len：可选的实际长度。
 * 返回值：合法返回 true，否则返回 false。
 * 备注：使用有界 strnlen，不读取 PLX_MAX_TOPIC+1 字节以外内容。
 */
bool plx_internal_valid_topic(const char *topic, size_t *topic_len);

/*
 * 功能：校验 epoll 传输帧并按精确 topic 同步执行回调。
 * 入参 plx：已完成订阅的上下文。
 * 入参 frame：1 字节 topic 长度、topic 和 payload 组成的帧。
 * 入参 frame_len：帧实际长度。
 * 返回值：处理事件返回 1，非法帧返回 PLX_ERR_PROTO。
 * 备注：消息指针仅在同步回调期间有效；共享后端不经过此函数。
 */
int plx_internal_handle_frame(plx_ctx_t *plx, const uint8_t *frame,
                              size_t frame_len);

/* 以下为七个公共 API 的后端实现钩子，语义与公共头文件一致。 */
int plx_backend_init(plx_ctx_t *plx);
void plx_backend_destroy(plx_ctx_t *plx);
int plx_backend_check(plx_ctx_t *plx);
int plx_backend_topic_init(plx_ctx_t *plx, const char *topic, size_t max_size);
int plx_backend_pub(plx_ctx_t *plx, const char *topic, const void *data,
                    size_t len);
int plx_backend_subscribe(plx_ctx_t *plx);
int plx_backend_unsubscribe(plx_ctx_t *plx);
int plx_backend_poll(plx_ctx_t *plx, int timeout_ms);

#endif
