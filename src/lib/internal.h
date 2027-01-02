/*
 * 文件：internal.h
 * 创建日期：2026-11-06
 * 功能：公共 API 层与共享内存后端之间的最小内部契约。
 * 历史：
 *   2026-11-12 将 socket 类型和端点缓存完整移入具体后端。
 *   2026-11-26 裁剪为只保留共享内存后端，删除编译期后端选择与数据报帧解析。
 *   2026-11-26 修正钩子数量说明并补齐头文件保护尾注释。
 *   2026-12-03 上下文改为订阅列表，每个订阅独立持有回调和后端绑定。
 *   2026-12-28 按新版 doc/coding-standards.md 统一头文件保护宏与编码。
 *   2026-12-30 增加网络导入上下文和订阅兴趣位操作。
 */
#ifndef PLEXUS_INTERNAL_H_
#define PLEXUS_INTERNAL_H_

#include "plexus/plexus.h"
#include "shm_protocol.h"

#include <stdatomic.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <time.h>

enum { PLX_IDLE, PLX_POLLING, PLX_RUNNING };
#define PLX_POLL_BATCH 32u
#define PLX_MAX_SUBSCRIPTIONS 64u

typedef struct plx_shm_topic_s plx_shm_topic_t;
typedef struct plx_subscription_s plx_subscription_t;

typedef struct plx_shm_state_s {
    struct plx_meta_s *meta;
    bool importer;
    bool stop_requested;
    uint64_t age_ns;
    uint64_t source_version, source_boot;
    int control_fd;
    uint32_t connection_id;      /* daemon 分配的控制连接 ID (0..4095) */
    bool connection_known;       /* 是否已从控制响应取得连接 ID */
    bool invalid;                /* 控制面失败后上下文失效，必须重新 plx_open */
    bool waitv_supported;        /* futex_waitv 可用性持久缓存 */
    plx_shm_topic_t *last_topic; /* 1-entry topic 查找缓存 */
    plx_shm_topic_t **buckets;
    size_t topic_count, bucket_count, occupied; /* occupied 包含已删除的探测位置。 */
    struct plx_page_s **pages; /* 小区域共享的页映射，按文件页号索引。 */
    struct plx_subscription_s **groups;
    uint64_t indexed_revision, rescan_at;
    unsigned next_group;
    bool indexed;
} plx_shm_state_t;

/* One logical subscription owns all its contiguous concrete matches. */
typedef struct plx_registration_s {
    plx_sub_id_t id;
    uint32_t set_slot;
    plx_cb_t callback;
    void *user_data;
    uint32_t matches;
    uint64_t watch_revision;
} plx_registration_t;

typedef struct plx_filter_s {
    uint64_t revision, boot, floor;
    bool origin_pending;
} plx_filter_t;

struct plx_subscription_s {
    plx_registration_t *registration;
    plx_shm_topic_t *topic_entry; /* NULL identifies the watch list head. */
    uint64_t cursor;
    plx_subscription_t *next, *in_group;
    plx_filter_t filter[]; /* Only direct registrations and remote matches. */
};

struct plx_ctx_s {
    plx_shm_state_t shm;
    plx_subscription_t *subscriptions;
    struct plx_timer_s *timers, *active_timer;
    plx_timer_id_t next_timer_id;
    plx_sub_id_t next_sub_id;
    size_t subscription_count;
    size_t poll_start;        /* 下一轮 poll 扫描起点，保证多订阅轮转公平 */
    _Atomic int poll_guard;   /* 互斥运行 poll 和 run */
};

/*
 * 功能：计算稳定的 FNV-1a 64 位 topic 哈希。
 * 入参 topic：已经校验的非空字符串。
 * 返回值：用于本机资源命名的 64 位哈希。
 * 备注：用于本机索引和网络配置一致性检查，不提供认证。
 */
uint64_t plx_internal_topic_hash(const char *topic);

/*
 * 功能：校验 topic 非空、不含星号且长度不超过 PLX_MAX_TOPIC。
 * 入参 topic：待校验字符串，允许为空指针。
 * 出参 topic_len：可选的实际长度。
 * 返回值：合法返回 true，否则返回 false。
 * 备注：使用有界 strnlen，不读取 PLX_MAX_TOPIC+1 字节以外内容。
 */
bool plx_internal_valid_topic(const char *topic, size_t *topic_len);

/* 测试停顿钩子阶段；仅在 PLX_TEST_HOOKS 构建中有效。 */
#define PLX_TEST_STAGE_RESERVED 1        /* 已占槽准备写（SeqLock 兼容别名） */
#define PLX_TEST_STAGE_CLAIMED 2         /* 已独占槽位，尚未写 payload */
#define PLX_TEST_STAGE_SLOT_COMMITTED 3  /* 槽位 SeqLock 已变偶，尚未切换 active_idx */
#define PLX_TEST_STAGE_COMMITTED 4       /* 已切换 active_idx，尚未递增门铃/唤醒 */
#define PLX_TEST_STAGE_PRE_WAIT 5        /* 已二次扫描，尚未进入 futex 等待 */
#define PLX_TEST_STAGE_ACTIVE_READ 6     /* 已选定 active 下标，尚未读取槽 */
#define PLX_TEST_STAGE_DIRECT_DOORBELL 7 /* 直唤已更新门铃，尚未检查等待位 */

#ifdef PLX_TEST_HOOKS
/* 由测试程序赋值；stage 取上面的宏，position 按阶段表示槽下标或版本号。 */
extern void (*plx_test_hook)(int stage, uint64_t position);
#endif

/* 以下为后端实现钩子，语义与公共头文件一致：
 * 前两个管理内嵌状态，其余用于映射、收发及统计。 */
void plx_backend_init(plx_ctx_t *plx);
void plx_backend_invalidate(plx_shm_state_t *state);
void plx_backend_prune(plx_ctx_t *plx);
void plx_backend_destroy(plx_ctx_t *plx);
int plx_backend_topic_init(plx_ctx_t *plx, const char *topic, size_t max_size);
int plx_backend_pub(plx_ctx_t *plx, const char *topic, const void *data,
                    size_t len);
int plx_backend_set(plx_ctx_t *plx, const char *topic, const void *data, size_t len,
                    int timeout_ms, bool wait_only);
uint64_t plx_now_ns(void);
void plx_notify_local(plx_meta_t *meta, unsigned index);
int plx_set_control(plx_shm_state_t *state, plxd_set_request_t *request, plxd_set_reply_t *reply);
int plx_set_submit(plx_shm_state_t *state, plx_meta_t *meta, plxd_set_request_t *request,
                   plx_set_slot_t *slot, const void *data, int timeout_ms);
void plx_set_complete(plx_meta_t *meta, int status);
int plx_backend_subscribe(plx_ctx_t *plx, plx_subscription_t *subscription, const char *pattern);
int plx_backend_unsubscribe(plx_ctx_t *plx, plx_subscription_t *subscription);
/* Stable until plx_close. For the daemon's single-threaded mirror context. */
plx_shm_topic_t *plx_backend_bind(plx_ctx_t *plx, const char *topic);
bool plx_backend_release_route(plx_ctx_t *plx, plx_shm_topic_t *entry, uint64_t idle);
uint64_t plx_backend_committed(plx_shm_topic_t *entry);
unsigned plx_backend_index(plx_ctx_t *plx, plx_shm_topic_t *entry);
bool plx_backend_interested(plx_ctx_t *plx, plx_shm_topic_t *entry);
int plx_backend_publish_entry(plx_ctx_t *plx, plx_shm_topic_t *entry, const void *data, size_t len);
int plx_backend_snapshot_entry(plx_ctx_t *plx, plx_shm_topic_t *entry, void *data,
                               size_t capacity, plx_snapshot_t *info);
int plx_internal_name(char *buf, size_t size, const char *format);
int plx_backend_poll(plx_ctx_t *plx, int timeout_ms);
int plx_backend_dispatch(plx_ctx_t *plx, const struct timespec *deadline, bool wait);
void plx_clear_timers(plx_ctx_t *plx);
int plx_backend_topic_stats(plx_ctx_t *plx, const char *topic,
                            plx_topic_stats_t *stats);

#endif /* PLEXUS_INTERNAL_H_ */
