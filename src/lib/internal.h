/*
 * 文件：internal.h
 * 创建日期：2026-11-06
 * 功能：公共 API 层与共享内存后端之间的最小内部契约。
 * 历史：
 *   2026-11-12 将 socket 类型和端点缓存完整移入具体后端。
 *   2026-11-26 裁剪为只保留共享内存后端，删除编译期后端选择与数据报帧解析。
 *   2026-11-26 修正钩子数量说明并补齐头文件保护尾注释。
 *   2026-12-03 上下文改为订阅列表，每个订阅独立持有回调和后端绑定。
 */
#ifndef PLEXUS_INTERNAL_H
#define PLEXUS_INTERNAL_H

#include "plexus/plexus.h"

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>

#define PLX_POLL_BATCH 32u
#define PLX_MAX_SUBSCRIPTIONS 64u

typedef struct plx_backend_sub_s plx_backend_sub_t;
typedef struct plx_subscription_s plx_subscription_t;

struct plx_subscription_s {
    plx_sub_id_t id;
    char topic[PLX_MAX_TOPIC + 1u];
    plx_cb_t callback;
    void *user_data;
    plx_backend_sub_t *backend;
    plx_subscription_t *next;
};

struct plx_ctx_s {
    void *backend_state;
    plx_subscription_t *subscriptions;
    plx_sub_id_t next_sub_id;
    size_t subscription_count;
};

/*
 * 功能：计算稳定的 FNV-1a 64 位 topic 哈希。
 * 入参 topic：已经校验的非空字符串。
 * 返回值：用于本机资源命名的 64 位哈希。
 * 备注：哈希只用于生成本机资源名，接收侧仍做精确字符串匹配。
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
 * 功能：读取指定进程的启动时间。
 * 入参 pid：目标进程号。
 * 出参 start_time：starttime 原值（clock ticks since boot）。
 * 返回值：成功 PLX_OK；进程不存在 PLX_ERR_NOTFOUND；读取或解析失败 PLX_ERR_IO。
 * 备注：用于订阅槽 owner token 和 PID 复用检测。
 */
int plx_internal_proc_start_time(pid_t pid, uint64_t *start_time);

/* 以下为后端实现钩子，语义与公共头文件一致：
 * 前三个管理生命周期，后五个对应公共 API。 */
int plx_backend_init(plx_ctx_t *plx);
void plx_backend_destroy(plx_ctx_t *plx);
int plx_backend_check(plx_ctx_t *plx);
int plx_backend_topic_init(plx_ctx_t *plx, const char *topic, size_t max_size);
int plx_backend_pub(plx_ctx_t *plx, const char *topic, const void *data,
                    size_t len);
int plx_backend_subscribe(plx_ctx_t *plx, plx_subscription_t *subscription);
int plx_backend_unsubscribe(plx_ctx_t *plx, plx_subscription_t *subscription);
int plx_backend_poll(plx_ctx_t *plx, int timeout_ms);
int plx_backend_topic_stats(plx_ctx_t *plx, const char *topic,
                            plx_topic_stats_t *stats);

#endif /* PLEXUS_INTERNAL_H */
