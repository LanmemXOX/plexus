/*
 * 创建日期: 2026-11-09
 * 功能: Plexus 最小公共 C API 声明。
 * 历史:
 *   2026-11-10 按 doc/coding-standards.md 统一头文件保护、类型标签和接口注释。
 *   2026-11-11 明确发布阻塞语义；接口和 ABI 保持不变。
 *   2026-11-13 新增 plx_topic_init，用固定 max_size 向 daemon 申请 topic 区域。
 *   2026-11-26 本分支裁剪为只保留共享内存后端，删除 epoll 相关说明。
 *   2026-11-26 plx_poll 备注改为共享 ring 口径，与当前实现一致。
 *   2026-12-01 发布 v0.1.0，增加库版本宏。
 *   2026-12-03 单上下文支持多订阅，订阅 ID 不再恒为 1；发布 v0.1.1。
 *   2026-12-03 发布 v0.1.2：最新值发布/订阅，PLX_ERR_AGAIN 改名为 PLX_ERR_BUSY。
 *   2026-12-03 发布 v0.1.3：进程级控制连接、topic 引用计数与逻辑销毁。
 *   2026-12-03 发布 v0.1.4：空闲区域复用，物理回收 topic 区域。
 *   2026-12-03 发布 v0.1.5：perf 适配单上下文与最新值语义。
 *   2026-12-03 发布 v0.1.6：topic doorbell 基座与消息槽写入门闩。
 *   2026-12-03 发布 v0.1.7：daemon 接管 topic 级通知唤醒。
 *   2026-12-03 发布 v0.1.8：发布热路径移除每包 flock。
 *   2026-12-03 发布 v0.1.9：通知模式、统计与 futex_waitv。
 *   2026-12-03 发布 v0.1.10：完成高进程数通知面验收。
 *   2026-12-03 发布 v0.2.0：通知面架构收口。
 *   2026-12-09 发布 v0.2.1：增加 perf baseline 脚本。
 *   2026-12-09 发布 v0.2.2：订阅者存活检测与死槽回收。
 *   2026-12-09 发布 v0.2.3：topic 区域代际与 notifier 同步。
 *   2026-12-09 发布 v0.2.4：订阅槽注册改为分片锁。
 *   2026-12-09 发布 v0.2.5：daemon 指标与 topic 统计输出。
 *   2026-12-09 发布 v0.2.6：扩展 perf 基线覆盖速率与少核多 topic。
 *   2026-12-09 暂停死订阅者 /proc 硬扫描回收，后续重新设计。
 *   2026-12-22 no-slot（协议 v10）：移除共享订阅槽，读游标改为进程本地。
 *   2026-12-22 协议 v11：等待者改为连接位图；发布区分预留/已提交位置；
 *               重入与并发 plx_poll 返回 PLX_ERR_BUSY；控制面失败后上下文失效。
 *   2026-12-22 协议 v12：独立 futex 等待字 doorbell（与 publishes 统计分离），
 *               发布与断连兜底都递增该字，避免只做 FUTEX_WAKE 造成漏唤醒。
 *   2026-12-22 发布 v0.3.0：no-slot 架构落地（协议 v12）。
 *   2026-12-25 发布 v0.3.1：固定 4 槽 SeqLock 池（协议 v13），默认 direct 门铃直唤。
 *   2026-12-30 v0.4.0 实验版，新增 plx_snapshot 和大对象容量定义。
 *   2026-12-30 v0.7.0 实验版，补充远端镜像的版本与年龄语义。
 *   2026-12-30 v0.7.1 增加 plx_set、本机逐订阅确认和远端接管回执。
 *   2026-12-30 v0.7.2 SET 写前等待，提交即返回，增加 plx_set_wait。
 *   2026-12-31 v0.7.3 独立 SET 共享槽、跨机订阅登记确认和重启隔离。
 *   2026-12-31 v0.7.4 通配订阅和按具体 topic 投递。
 *   2026-12-31 v0.7.5 精确订阅支持等待发布端初始化。
 */

#ifndef PLEXUS_PLEXUS_H_
#define PLEXUS_PLEXUS_H_

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* 当前库版本；字符串形式与 Makefile 的 PLEXUS_VERSION 保持一致。 */
#define PLX_VERSION_MAJOR 0u
#define PLX_VERSION_MINOR 29u
#define PLX_VERSION_PATCH 0u
#define PLX_VERSION_STRING "0.29.0"

/* 本版本提供最小可用收发路径，ABI 尚未冻结。 */
#define PLX_MAX_TOPIC 64u
#define PLX_MAX_PAYLOAD 4096u
/* 大对象模式，仅本机。以 max_size 为单个对象的上限。 */
#define PLX_LARGE_THRESHOLD (1024u * 1024u)
#define PLX_LARGE_MAX UINT32_C(2147483648)

typedef struct plx_ctx_s plx_ctx_t;
typedef int plx_sub_id_t;
typedef int plx_timer_id_t;
typedef void (*plx_timer_cb_t)(plx_ctx_t *ctx, void *ud);

/* 传 NULL 表示使用默认配置；传非 NULL 时 size 必须等于 sizeof(plx_config_t)。
 * size 只用于 ABI 大小校验，不改变 topic/payload 上限。 */
typedef struct plx_config_s {
    uint32_t size;
} plx_config_t;

/* topic 通知面统计；size 用于 ABI 大小校验。
 * waiters 为当前登记等待的连接数，publishes 为累计发布数。
 * wakes 为发布者尝试调用 FUTEX_WAKE 的次数，不是实际唤醒的线程数，
 * 不含 daemon 断连兜底唤醒。notifications 与 wakes 相同，保留用于 ABI 兼容。 */
typedef struct plx_topic_stats_s {
    uint32_t size;
    uint32_t waiters;
    uint64_t publishes;
    uint64_t notifications;
    uint64_t wakes;
} plx_topic_stats_t;

enum { PLX_MSG_PUB = 1, PLX_MSG_SET = 2 };

/* 仅在本次回调中有效。PUB 的时间与版本取自本次读取的同一槽，
 * stamp_ns 使用本机单调时钟，镜像的 age_ns 不计在途时间。
 * SET 的时间与版本字段为零，delivery_id 为本机 daemon 投递编号。 */
typedef struct plx_msg_s {
    const char *topic;
    const void *data;
    size_t len;
    uint32_t kind, remote;
    uint64_t version, source_version, stamp_ns, age_ns, delivery_id;
} plx_msg_t;

typedef void (*plx_cb_t)(plx_msg_t *msg, void *user_data);

enum {
    PLX_OK = 0,
    PLX_ERR_INVAL = -1,
    PLX_ERR_NOMEM = -2,
    PLX_ERR_NOTFOUND = -5,
    PLX_ERR_LIMIT = -7,
    PLX_ERR_PROTO = -9,
    PLX_ERR_BUSY = -11,
    PLX_ERR_AGAIN = PLX_ERR_BUSY, /* deprecated alias */
    PLX_ERR_IO = -12,
    PLX_ERR_TIMEOUT = -13,
    PLX_ERR_DELIVERY = -14
};

/*
 * 功能：创建独立上下文。
 * 入参 cfg：NULL 表示使用默认配置；非 NULL 时 size 必须等于 sizeof(plx_config_t)。
 * 返回值：成功返回上下文指针；失败返回 NULL。
 * 备注：同一进程可打开多个独立上下文。每个上下文只由一个线程操作。
 *       上下文使用 plx_close 释放；首次初始化、写入或订阅时连接 daemon。
 */
plx_ctx_t *plx_open(const plx_config_t *cfg);

/*
 * 功能：释放上下文及其持有的订阅资源。
 * 入参 plx：上下文，可以为 NULL。
 * 返回值：无。
 * 备注：非 NULL 且仍有订阅时，会先尝试退订再释放。
 */
void plx_close(plx_ctx_t *plx);

/*
 * 功能：初始化一个 topic 的固定写入区域。
 * 入参 plx：已打开上下文，不得为空。
 * 入参 topic：完整 topic，非空且长度不超过 PLX_MAX_TOPIC。
 * 入参 max_size：常规模式为 ring 区域大小，达到 PLX_LARGE_THRESHOLD 后为大对象上限。
 * 返回值：成功返回 PLX_OK；参数、容量或 daemon 分配失败返回 PLX_ERR_* 负数。
 * 备注：区域由 daemon 按页分配一次，不动态扩容；同一 topic 重复初始化必须
 *       使用相同 max_size。可选预分配，订阅端自动发现和映射。
 *       网络源启动时，首次发现等待最多一个租约。
 */
int plx_topic_init(plx_ctx_t *plx, const char *topic, size_t max_size);

/* 显式指定变长载荷上限，可选 1 至 8、64、256、512、1152 和 2048 字节。 */
int plx_topic_init_small(plx_ctx_t *plx, const char *topic, size_t payload_limit);

/* 已确认接管此源的远端节点数，不含本机。瞬时快照，错误返回负数。 */
int plx_topic_targets(plx_ctx_t *plx, const char *topic);

/*
 * 功能：一步发布原始字节。
 * 入参 plx：上下文，不得为空。
 * 入参 topic：完整 topic，非空且长度不超过 PLX_MAX_TOPIC。
 * 入参 data：payload 起始地址；len 为 0 时可为 NULL。
 * 入参 len：payload 字节数，常规模式上限 PLX_MAX_PAYLOAD，大对象模式上限 max_size。
 * 返回值：成功返回 PLX_OK；参数非法或写入路径失败返回 PLX_ERR_* 负数错误码。
 *         没有可覆盖的槽位时返回 PLX_ERR_BUSY（其余槽被暂停/未回收写者独占，
 *         或只剩最后一个已提交样本），发布不因订阅者慢而阻塞。
 * 备注：直接 PUB 或 SET 创建时按 len 定长，后续两种操作均须等长，含 0 字节。
 *       显式初始化创建的区域允许在上限内变长。重复初始化不能修改既有规则。
 *       传统网络路由的物理容量仍为 4096 B，大对象需预先初始化。
 *       首次映射会访问 daemon，网络源发现最多等待一个租约。
 *       无论有没有订阅者都写入 ring；订阅者只取最新可读值，
 *       不保证逐条收到，也不记录 gap。
 */
int plx_pub(plx_ctx_t *plx, const char *topic, const void *data, size_t len);

/* 非阻塞提交 SET。仅当同 topic 上一条还在等待本机回调或远端接管时，
 * 才按 timeout_ms 等待可写。0 表示立即试写，负值非法。超时未提交本条。
 * 成功后可立即复用 data。空订阅也写入共享槽并立即完成，不补发。
 * 首次写入沿用 plx_pub 的自动初始化，初始化耗时不计入写前等待。
 * SET 不改变 PUB 快照。plx_run 回调中仅允许 timeout_ms == 0。
 * 本机上限 PLX_MAX_PAYLOAD，有跨机订阅时上限 PLX_SET_REMOTE_MAX。 */
#define PLX_SET_REMOTE_MAX 1092u
int plx_set(plx_ctx_t *plx, const char *topic, const void *data, size_t len,
            int timeout_ms);

/* 等待源 topic 空闲并返回最近的 SET 结果。0 毫秒只查询，未完成返回 BUSY。
 * 等待超时不会撤销已提交的 SET。远端持续无回执时可返回 DELIVERY，
 * 此时目标可能已经执行。多个发布者共享同一 topic 的状态。
 * 无映射返回 NOTFOUND，不创建 topic。回调中返回 BUSY。 */
int plx_set_wait(plx_ctx_t *plx, const char *topic, int timeout_ms);

/* age_ns 为发布到本地读取的时间。镜像按发送前源端年龄加本地驻留时间估算，
 * 不计在途时间。version 是本机提交序号，source_version 是源端序号。 */
typedef struct plx_snapshot_s {
    uint64_t version;
    uint64_t source_version;
    uint64_t age_ns;
    uint32_t len;
    uint32_t remote;
} plx_snapshot_t;

/*
 * 读取 topic 最新小样本到调用方容量为 capacity 的 data 中，不推进订阅游标。
 * plx、topic、data 和 info 必须有效。成功返回 PLX_OK 并填写 info。
 * 尚无样本返回 NOTFOUND，容量不足或大对象返回 LIMIT，争用返回 BUSY。
 */
int plx_snapshot(plx_ctx_t *plx, const char *topic, void *data, size_t capacity,
                 plx_snapshot_t *info);

/*
 * 功能：读取指定 topic 的发布/通知统计。
 * 入参 plx：已打开上下文，不得为空。
 * 入参 topic：已初始化的完整 topic。
 * 出参 stats：调用方提供，size 必须等于 sizeof(plx_topic_stats_t)。
 * 返回值：成功 PLX_OK；参数非法 PLX_ERR_INVAL；topic 未初始化 PLX_ERR_NOTFOUND。
 * 备注：统计来自共享内存原子计数，只做观测，不参与收发路径。
 */
int plx_topic_stats(plx_ctx_t *plx, const char *topic,
                    plx_topic_stats_t *stats);

/*
 * 功能：为上下文注册一个订阅。
 * 入参 plx：上下文，不得为空。
 * 入参 pattern：1 至 PLX_MAX_TOPIC 字节。无星号时精确匹配。星号可以匹配
 *       零个或多个任意字符，包括斜杠。只有订阅模式允许星号。
 * 入参 cb：消息回调，不得为空。
 * 入参 ud：回调用户数据，可为 NULL，原样传给回调。
 * 返回值：成功返回唯一正订阅 ID；失败返回 PLX_ERR_* 负数错误码。
 * 备注：同一上下文可注册多个订阅；超过内部上限返回 PLX_ERR_LIMIT。
 *       直接订阅 "node-info*" 即可匹配已有及后续创建的 topic。
 *       无匹配时也可登记，回调中的 msg->topic 始终为实际名称。
 *       重叠订阅分别回调。一个 ID 可退订整个模式。
 *       不能在有限重试内读取当前已提交版本时返回 PLX_ERR_BUSY。
 *       只回调新发布的数据。跨机登记最多等待一个租约，离线时本机仍可登记，
 *       源端获知订阅后才会将该节点纳入后续 SET。
 */
plx_sub_id_t plx_sub(plx_ctx_t *plx, const char *pattern, plx_cb_t cb, void *ud);

/* 保留原订阅名称，两种入口返回的 ID 均由 plx_unsubscribe 释放。 */
plx_sub_id_t plx_subscribe(plx_ctx_t *plx, const char *pattern,
                           plx_cb_t cb, void *ud);

/* 在单调时钟上调度。周期必须为正，单次延时允许为零。
 * 成功返回正 ID，失败返回 PLX_ERR_*。定时器只由 plx_run 驱动。
 * 首次到期从登记时起算，周期任务错过的触发合并为一次。 */
plx_timer_id_t plx_timer(plx_ctx_t *plx, int period_ms, plx_timer_cb_t cb, void *ud);
plx_timer_id_t plx_delay(plx_ctx_t *plx, int delay_ms, plx_timer_cb_t cb, void *ud);
int plx_timer_cancel(plx_ctx_t *plx, plx_timer_id_t id);

/* 同一线程同步执行消息及定时回调，直到 plx_stop、无任务或出错。
 * 回调可用 plx_pub 和超时为 0 的 plx_set。禁止递归运行、修改订阅或关闭。
 * plx_stop 由当前循环的回调调用，完成该回调及应答后返回，允许再次运行。 */
int plx_run(plx_ctx_t *plx);
int plx_stop(plx_ctx_t *plx);

/*
 * 功能：取消指定订阅并清理本机订阅资源。
 * 入参 plx：上下文，可以为 NULL（此时返回 PLX_ERR_NOTFOUND）。
 * 入参 id：plx_subscribe 返回的订阅 ID。
 * 返回值：成功返回 PLX_OK；上下文或 ID 无效返回 PLX_ERR_NOTFOUND；
 *         清理失败返回 PLX_ERR_IO。
 * 备注：最后一个绑定退出后释放订阅自动获得的映射和配额。
 *       写入和显式初始化的映射保留到 close。回调内退订返回 BUSY。
 */
int plx_unsubscribe(plx_ctx_t *plx, plx_sub_id_t id);

/*
 * 功能：等待并同步处理本机订阅事件。
 * 入参 plx：上下文，不得为空且必须至少有一个订阅。
 * 入参 timeout_ms：大于 0 表示等待毫秒数，0 表示立即检查，-1 表示持续等待。
 * 返回值：处理到一个及以上事件返回 1；超时返回 0；失败返回 PLX_ERR_* 负数错误码。
 * 备注：一次调用最多处理内部批量常量条已提交消息，返回 1 后由调用方继续 poll；
 *       回调在调用线程内逐条同步执行。同一上下文的重入或并发 poll 返回
 *       PLX_ERR_BUSY；回调内禁止 unsubscribe、close、plx_set 和 plx_set_wait。
 */
int plx_poll(plx_ctx_t *plx, int timeout_ms);

#ifdef __cplusplus
}
#endif

#endif /* PLEXUS_PLEXUS_H_ */
