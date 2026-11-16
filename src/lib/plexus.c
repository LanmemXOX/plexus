/*
 * 创建日期: 2026-11-06
 * 功能: 公共 API、参数校验、订阅状态和后端分发。
 * 历史:
 *   2026-11-12 将 AF_UNIX、目录缓存和传输细节完整迁入具体后端。
 */
#include "internal.h"

#include <inttypes.h>
#include <stdlib.h>
#include <string.h>

uint64_t plx_internal_topic_hash(const char *topic)
{
    uint64_t hash = UINT64_C(14695981039346656037);

    while (*topic != '\0') {
        hash ^= (uint8_t)*topic;
        hash *= UINT64_C(1099511628211);
        topic++;
    }
    return hash;
}

bool plx_internal_valid_topic(const char *topic, size_t *topic_len)
{
    size_t length = 0u;
    bool valid = false;

    if (topic != NULL) {
        length = strnlen(topic, PLX_MAX_TOPIC + 1u);
        if (length > 0u && length <= PLX_MAX_TOPIC) {
            valid = true;
        }
    }
    if (valid && topic_len != NULL) {
        *topic_len = length;
    }
    return valid;
}

int plx_internal_handle_frame(plx_ctx_t *plx, const uint8_t *frame,
                              size_t frame_len)
{
    plx_msg_t message;
    char topic[PLX_MAX_TOPIC + 1u];
    size_t topic_len = 0u;
    size_t payload_len = 0u;
    const void *nul = NULL;
    int result = PLX_OK;

    (void)memset(&message, 0, sizeof(message)); /* 返回值仅为目标地址。 */
    (void)memset(topic, 0, sizeof(topic)); /* 返回值仅为目标地址。 */
    if (frame_len < 1u || frame_len > PLX_FRAME_SIZE) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    topic_len = frame[0];
    if (topic_len == 0u || topic_len > PLX_MAX_TOPIC ||
        frame_len < 1u + topic_len) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    nul = memchr(frame + 1u, '\0', topic_len);
    if (nul != NULL) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    if (topic_len != strlen(plx->topic) ||
        memcmp(frame + 1u, plx->topic, topic_len) != 0) {
        result = 1;
        goto out;
    }
    payload_len = frame_len - 1u - topic_len;
    if (payload_len > PLX_MAX_PAYLOAD) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    (void)memcpy(topic, frame + 1u, topic_len); /* 返回值仅为目标地址。 */
    topic[topic_len] = '\0';
    message.topic = topic;
    message.data = frame + 1u + topic_len;
    message.len = payload_len;
    plx->callback(&message, plx->user_data);
    result = 1;

out:
    return result;
}

/*
 * 功能：打开并初始化一个 Plexus 上下文。
 * 入参 cfg：NULL 使用默认配置；非 NULL 时校验 size 字段。
 * 返回值：成功返回上下文指针，失败返回 NULL。
 * 备注：传输资源完全由编译期选择的后端持有。
 */
plx_ctx_t *plx_open(const plx_config_t *cfg)
{
    plx_ctx_t *plx = NULL;
    int result = PLX_OK;

    if (cfg != NULL && cfg->size != sizeof(*cfg)) {
        goto out;
    }
    plx = calloc(1u, sizeof(*plx));
    if (plx == NULL) {
        goto out;
    }
    result = plx_backend_init(plx);
    if (result != PLX_OK) {
        goto context_fail;
    }
    goto out;

context_fail:
    plx_backend_destroy(plx);
    free(plx);
    plx = NULL;
out:
    return plx;
}

/*
 * 功能：关闭上下文并释放后端及公共订阅状态。
 * 入参 plx：plx_open 返回的上下文，允许 NULL。
 * 返回值：无。
 * 备注：不得在回调内关闭当前上下文。
 */
void plx_close(plx_ctx_t *plx)
{
    int result = PLX_OK;

    if (plx == NULL) {
        goto out;
    }
    if (plx->subscribed) {
        result = plx_backend_unsubscribe(plx);
        (void)result; /* close 不返回错误，继续释放其余资源。 */
    }
    plx_backend_destroy(plx);
    free(plx);
    plx = NULL;

out:
    return;
}

/*
 * 功能：初始化当前后端的固定 topic 写入区域。
 * 入参 plx：已打开上下文。
 * 入参 topic：1～64 字节精确主题。
 * 入参 max_size：topic 区域总字节上限，必须大于 0。
 * 返回值：成功 PLX_OK，参数或后端分配失败返回负数。
 * 备注：shared memory 后端只通过 daemon 分配；epoll 后端为空操作。
 */
int plx_topic_init(plx_ctx_t *plx, const char *topic, size_t max_size)
{
    size_t topic_len = 0u;
    int result = PLX_OK;

    if (plx == NULL || !plx_internal_valid_topic(topic, &topic_len) ||
        max_size == 0u) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    result = plx_backend_check(plx);
    if (result != PLX_OK) {
        goto out;
    }
    result = plx_backend_topic_init(plx, topic, max_size);

out:
    return result;
}

/*
 * 功能：通过当前后端发布原始字节。
 * 入参 plx：已打开上下文。
 * 入参 topic：1～64 字节精确主题。
 * 入参 data：payload 地址；len 为 0 时允许 NULL。
 * 入参 len：payload 长度，最大 4096 字节。
 * 返回值：成功 PLX_OK，队列满 PLX_ERR_AGAIN，其他失败为负数。
 * 备注：公共层只校验参数，不接触 socket、共享内存或文件系统。
 */
int plx_pub(plx_ctx_t *plx, const char *topic, const void *data, size_t len)
{
    size_t topic_len = 0u;
    int result = PLX_OK;

    if (plx == NULL || !plx_internal_valid_topic(topic, &topic_len) ||
        len > PLX_MAX_PAYLOAD || (len > 0u && data == NULL)) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    result = plx_backend_check(plx);
    if (result != PLX_OK) {
        goto out;
    }
    result = plx_backend_pub(plx, topic, data, len);

out:
    return result;
}

/*
 * 功能：订阅精确 topic 并登记同步回调。
 * 入参 plx：已打开且未订阅的上下文。
 * 入参 pattern：完整主题字符串，不支持通配符。
 * 入参 cb：非空回调。
 * 入参 ud：原样传递的用户指针。
 * 返回值：成功返回 1，失败返回 PLX_ERR_* 负数。
 * 备注：后端成功后才公开 subscribed 状态。
 */
plx_sub_id_t plx_subscribe(plx_ctx_t *plx, const char *pattern, plx_cb_t cb,
                           void *ud)
{
    size_t topic_len = 0u;
    int result = PLX_OK;

    if (plx == NULL || cb == NULL || plx->subscribed ||
        !plx_internal_valid_topic(pattern, &topic_len)) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    result = plx_backend_check(plx);
    if (result != PLX_OK) {
        goto out;
    }
    (void)memcpy(plx->topic, pattern, topic_len + 1u); /* 返回值仅为目标地址。 */
    plx->callback = cb;
    plx->user_data = ud;
    result = plx_backend_subscribe(plx);
    if (result < 0) {
        goto subscribe_fail;
    }
    plx->subscribed = true;
    result = 1;
    goto out;

subscribe_fail:
    (void)memset(plx->topic, 0, sizeof(plx->topic)); /* 返回值仅为目标地址。 */
    plx->callback = NULL;
    plx->user_data = NULL;
out:
    return result;
}

/*
 * 功能：退订当前 topic 并释放后端订阅资源。
 * 入参 plx：具有有效订阅的上下文。
 * 入参 id：当前唯一订阅 ID 1。
 * 返回值：成功 PLX_OK，状态或清理失败返回负数。
 * 备注：后端清理失败时保留公共状态，允许使用相同 ID 重试。
 */
int plx_unsubscribe(plx_ctx_t *plx, plx_sub_id_t id)
{
    int result = PLX_OK;

    if (plx == NULL || id != 1 || !plx->subscribed) {
        result = PLX_ERR_NOTFOUND;
        goto out;
    }
    result = plx_backend_unsubscribe(plx);
    if (result == PLX_OK) {
        plx->subscribed = false;
        (void)memset(plx->topic, 0, sizeof(plx->topic)); /* 返回值仅为目标地址。 */
        plx->callback = NULL;
        plx->user_data = NULL;
    }

out:
    return result;
}

/*
 * 功能：等待订阅事件并由后端同步执行回调。
 * 入参 plx：已订阅上下文。
 * 入参 timeout_ms：正数有限等待，0 立即检查，-1 持续等待。
 * 返回值：至少处理一个事件返回 1，超时 0，失败为负数。
 * 备注：回调内禁止 close、unsubscribe 和递归 poll。
 */
int plx_poll(plx_ctx_t *plx, int timeout_ms)
{
    int result = PLX_OK;

    if (plx == NULL || timeout_ms < -1 || !plx->subscribed ||
        plx->callback == NULL) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    result = plx_backend_poll(plx, timeout_ms);

out:
    return result;
}
