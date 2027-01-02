/*
 * 创建日期: 2026-11-06
 * 功能: 公共 API、参数校验、订阅状态和后端分发。
 * 历史:
 *   2026-11-12 将 AF_UNIX、目录缓存和传输细节完整迁入具体后端。
 *   2026-11-26 裁剪为只保留共享内存后端，删除数据报帧解析。
 *   2026-11-26 精简公共层：删除多余局部变量、统一返回值判断和清理段。
 *   2026-12-03 支持单上下文多订阅，按订阅 ID 管理列表。
 *   2026-12-28 按新版 doc/coding-standards.md 补齐函数注释、释放置空与显式返回值检查。
 *   2026-12-30 支持多实例与大对象，退订同步撤销兴趣位。
 */
#include "internal.h"

#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <string.h>

/* 按 UID 和可选实例名构造本机资源名。实例名不允许包含路径分隔符。 */
int plx_internal_name(char *buf, size_t size, const char *format)
{
    const char *instance = getenv("PLX_INSTANCE");
    int n = snprintf(buf, size, format, (unsigned long)getuid());
    int result = PLX_ERR_INVAL;

    if (n < 0 || (size_t)n >= size) {
        goto out;
    }
    if (instance != NULL && *instance != '\0') {
        if (strlen(instance) > 24u || strlen(instance) + (size_t)n + 2u > size ||
            strspn(instance, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-") != strlen(instance)) {
            goto out;
        }
        buf[n] = '-';
        memcpy(buf + n + 1, instance, strlen(instance) + 1u);
    }
    result = PLX_OK;
out:
    return result;
}

/*
 * 功能：计算稳定的 FNV-1a 64 位 topic 哈希。
 * 入参 topic：已经校验的非空字符串。
 * 返回值：用于本机资源命名的 64 位哈希。
 * 备注：用于本机索引和网络配置一致性检查，不提供认证。
 */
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

/*
 * 功能：校验 topic 非空且长度不超过 PLX_MAX_TOPIC。
 * 入参 topic：待校验字符串，允许为空指针。
 * 出参 topic_len：可选的实际长度。
 * 返回值：合法返回 true，否则返回 false。
 * 备注：使用有界 strnlen，不读取 PLX_MAX_TOPIC+1 字节以外内容。
 */
static bool plx_valid_pattern(const char *topic, size_t *topic_len)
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

/* Names used for init, publication and snapshots must be concrete. */
bool plx_internal_valid_topic(const char *topic, size_t *topic_len)
{
    return plx_valid_pattern(topic, topic_len) && !strchr(topic, '*');
}

/*
 * 功能：打开并初始化一个 Plexus 上下文。
 * 入参 cfg：NULL 使用默认配置；非 NULL 时校验 size 字段。
 * 返回值：成功返回上下文指针，失败返回 NULL。
 * 备注：同一进程可打开多个独立上下文。每个上下文只由一个线程操作。
 *       传输资源由共享内存后端持有，首次初始化、写入或订阅时连接 daemon。
 */
plx_ctx_t *plx_open(const plx_config_t *cfg)
{
    plx_ctx_t *plx = NULL;

    if (cfg != NULL && cfg->size != sizeof(*cfg)) {
        goto out;
    }
    plx = calloc(1u, sizeof(*plx));
    if (plx == NULL) {
        goto out;
    }
    plx->next_timer_id = 1;
    plx->next_sub_id = 1;
    atomic_init(&plx->poll_guard, 0);
    plx_backend_init(plx);

out:
    return plx;
}

/* A watch and all its matches are adjacent, even after late discovery.
 * Allocation failure before insertion uses the same teardown path. */
static void plx_free_registration(plx_subscription_t **link)
{
    plx_registration_t *registration = (*link)->registration;
    do {
        plx_subscription_t *sub = *link;
        *link = sub->next;
        free(sub);
    } while (*link && (*link)->registration == registration);
    free(registration);
}

/*
 * 功能：关闭上下文并释放后端及公共订阅状态。
 * 入参 plx：plx_open 返回的上下文，允许 NULL。
 * 返回值：无。
 * 备注：不得在回调内关闭当前上下文。
 */
void plx_close(plx_ctx_t *plx)
{
    if (plx == NULL || atomic_load(&plx->poll_guard)) {
        goto out;
    }
    plx_clear_timers(plx);
    while (plx->subscriptions != NULL) {
        plx_free_registration(&plx->subscriptions);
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
 * 备注：topic 区域由 daemon 按页分配并缓存，重复调用不得改变大小。
 */
int plx_topic_init(plx_ctx_t *plx, const char *topic, size_t max_size)
{
    bool valid = false;
    int result = PLX_OK;

    valid = plx_internal_valid_topic(topic, NULL);
    if (plx == NULL || !valid || max_size < PLX_SHM_MIN_REGION_SIZE) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    result = plx_backend_topic_init(plx, topic, max_size);

out:
    return result;
}

int plx_topic_init_small(plx_ctx_t *plx, const char *topic, size_t payload_limit)
{
    if (!plx || !plx_small(payload_limit) || !plx_internal_valid_topic(topic, NULL)) {
        return PLX_ERR_INVAL;
    }
    return plx_backend_topic_init(plx, topic, payload_limit);
}

/*
 * 功能：通过当前后端发布原始字节。
 * 入参 plx：已打开上下文。
 * 入参 topic：1～64 字节精确主题。
 * 入参 data：payload 地址；len 为 0 时允许 NULL。
 * 入参 len：payload 长度，上限由 topic 的初始化大小决定。
 * 返回值：成功 PLX_OK，参数或写入路径失败返回负数。
 * 备注：公共层只校验参数，不直接接触共享内存或 futex；发布不等订阅者消费。
 */
int plx_pub(plx_ctx_t *plx, const char *topic, const void *data, size_t len)
{
    bool valid = false;
    int result = PLX_OK;

    valid = plx_internal_valid_topic(topic, NULL);
    if (plx == NULL || !valid || len > PLX_LARGE_MAX ||
        (len > 0u && data == NULL)) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    result = plx_backend_pub(plx, topic, data, len);

out:
    return result;
}

/* 仅等待前一次 SET 释放写入资格，普通发布热路径不经过此处。 */
int plx_set(plx_ctx_t *plx, const char *topic, const void *data, size_t len,
            int timeout_ms)
{
    int result = PLX_ERR_INVAL;

    if (plx != NULL && plx_internal_valid_topic(topic, NULL) &&
        (len == 0u || data != NULL) && timeout_ms >= 0) {
        int mode = atomic_load(&plx->poll_guard);
        if (len > PLX_MAX_PAYLOAD) {
            result = PLX_ERR_LIMIT;
        } else if (mode != PLX_IDLE && (timeout_ms || mode != PLX_RUNNING)) {
            result = PLX_ERR_BUSY;
        } else {
            result = plx_backend_set(plx, topic, data, len, timeout_ms, false);
        }
    }
    return result;
}

/* 只检查或等待当前 topic 排空，不产生新消息。 */
int plx_set_wait(plx_ctx_t *plx, const char *topic, int timeout_ms)
{
    int result = PLX_ERR_INVAL;

    if (plx != NULL && plx_internal_valid_topic(topic, NULL) && timeout_ms >= 0) {
        result = atomic_load(&plx->poll_guard) ? PLX_ERR_BUSY :
                 plx_backend_set(plx, topic, NULL, 0u, timeout_ms, true);
    }
    return result;
}

/*
 * 功能：读取指定 topic 的发布/通知统计。
 * 入参 plx：上下文，不得为空。
 * 入参 topic：已初始化的完整 topic。
 * 出参 stats：调用方提供，size 必须等于 sizeof(plx_topic_stats_t)。
 * 返回值：成功 PLX_OK；参数非法 PLX_ERR_INVAL；topic 未初始化 PLX_ERR_NOTFOUND。
 */
int plx_topic_stats(plx_ctx_t *plx, const char *topic,
                    plx_topic_stats_t *stats)
{
    bool valid = false;
    int result = PLX_OK;

    valid = plx_internal_valid_topic(topic, NULL);
    if (plx == NULL || !valid || stats == NULL ||
        stats->size != sizeof(*stats)) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    result = plx_backend_topic_stats(plx, topic, stats);

out:
    return result;
}

/*
 * 功能：订阅精确 topic 或带星号的模式并登记同步回调。
 * 入参 plx：已打开上下文，可同时持有多个订阅。
 * 入参 pattern：完整主题字符串或带星号的模式。
 * 入参 cb：非空回调。
 * 入参 ud：原样传递的用户指针。
 * 返回值：成功返回唯一正订阅 ID，失败返回 PLX_ERR_* 负数。
 * 备注：后端成功后才把订阅加入公共列表。
 */
plx_sub_id_t plx_subscribe(plx_ctx_t *plx, const char *pattern, plx_cb_t cb,
                           void *ud)
{
    size_t topic_len = 0u;
    plx_subscription_t *subscription = NULL;
    plx_subscription_t *tail;
    bool valid = false;
    int result = PLX_OK;

    valid = plx_valid_pattern(pattern, &topic_len);
    if (plx == NULL || cb == NULL || !valid || plx->next_sub_id <= 0) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    if (atomic_load(&plx->poll_guard)) {
        return PLX_ERR_BUSY;
    }
    if (plx->subscription_count >= PLX_MAX_SUBSCRIPTIONS ||
        plx->next_sub_id == INT_MAX) {
        result = PLX_ERR_LIMIT;
        goto out;
    }
    subscription = calloc(1u, sizeof(*subscription) + sizeof(plx_filter_t));
    if (subscription == NULL) {
        result = PLX_ERR_NOMEM;
        goto out;
    }
    subscription->registration = calloc(1u, sizeof(*subscription->registration));
    if (!subscription->registration) {
        result = PLX_ERR_NOMEM;
        goto out;
    }
    subscription->registration->id = plx->next_sub_id;
    subscription->registration->callback = cb;
    subscription->registration->user_data = ud;
    result = plx_backend_subscribe(plx, subscription, pattern);
    if (result != PLX_OK) {
        plx_backend_prune(plx);
        goto out;
    }
    tail = subscription;
    while (tail->next) {
        tail = tail->next;
    }
    tail->next = plx->subscriptions;
    plx->subscriptions = subscription;
    plx->subscription_count++;
    plx->next_sub_id++;
    result = subscription->registration->id;
    subscription = NULL;

out:
    if (subscription) {
        plx_free_registration(&subscription);
    }
    return result;
}

plx_sub_id_t plx_sub(plx_ctx_t *plx, const char *pattern, plx_cb_t cb, void *ud)
{
    return plx_subscribe(plx, pattern, cb, ud);
}

/*
 * 功能：按订阅 ID 退订并释放本地订阅节点。
 * 入参 plx：具有有效订阅的上下文。
 * 入参 id：plx_subscribe 返回的订阅 ID。
 * 返回值：成功 PLX_OK，上下文为空或未找到 ID 则返回 PLX_ERR_NOTFOUND。
 * 备注：显式初始化的 topic 继续保留，自动映射随最后一个绑定释放。
 */
int plx_unsubscribe(plx_ctx_t *plx, plx_sub_id_t id)
{
    plx_subscription_t **link = NULL;
    plx_subscription_t *subscription = NULL;
    int result = PLX_OK;

    if (plx == NULL) {
        result = PLX_ERR_NOTFOUND;
        goto out;
    }
    if (atomic_load(&plx->poll_guard)) {
        return PLX_ERR_BUSY;
    }
    link = &plx->subscriptions;
    while (*link != NULL && (*link)->registration->id != id) {
        link = &(*link)->next;
    }
    subscription = *link;
    if (subscription == NULL) {
        result = PLX_ERR_NOTFOUND;
        goto out;
    }
    result = plx_backend_unsubscribe(plx, subscription);
    if (result != PLX_OK) {
        goto out;
    }
    plx_free_registration(link);
    plx->subscription_count--;
    plx_backend_prune(plx);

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

    if (plx == NULL || timeout_ms < -1) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    result = plx_backend_poll(plx, timeout_ms);

out:
    return result;
}
