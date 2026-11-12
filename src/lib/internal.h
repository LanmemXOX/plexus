/*
 * 创建日期: 2026-11-11
 * 功能: Plexus lib 公共上下文、报文处理和后端内部接口。
 * 历史:
 *   2026-11-11 为支撑 A/B 后端拆分内部契约。
 */

#ifndef PLEXUS_INTERNAL_H_
#define PLEXUS_INTERNAL_H_

#include "backend_config.h"

#include <plexus/plexus.h>

#include <stdbool.h>
#include <stdint.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/un.h>

#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif

#define PLX_FRAME_SIZE (1u + (PLX_MAX_TOPIC + PLX_MAX_PAYLOAD))
#define PLX_ENDPOINT_MAX (sizeof(((struct sockaddr_un *)0)->sun_path))

/* 端点缓存初始槽位数：按需扩容，单个上下文可缓存任意多个 topic 的端点名单。 */
#define PLX_CACHE_INITIAL_SLOTS 8u

/* 单次 plx_poll 最多取走的数据报数，避免突发流量下反复回到事件等待。 */
#define PLX_POLL_BATCH 32u

struct plx_endpoint_list_s {
    struct sockaddr_un *items;
    size_t count;
    size_t capacity;
};

/*
 * 单个 topic 的端点发现缓存。
 * dir/info 记录目录身份与元数据快照；watch_fd 为该目录的 inotify 监听句柄。
 * 监听有效时无需在发布热路径重复 stat；收到目录事件后清空槽位并重新扫描。
 */
struct plx_cache_slot_s {
    char dir[160];
    struct stat info;
    struct plx_endpoint_list_s list;
    int watch_fd;
    bool valid;
    bool watch_active;
    uint64_t last_used;
};

struct plx_ctx_s {
    int fd;
    int inotify_fd;
    void *backend_state;
    bool subscribed;
    bool runtime_ready;
    char topic[PLX_MAX_TOPIC + 1u];
    char endpoint[PLX_ENDPOINT_MAX];
    plx_cb_t callback;
    void *user_data;
    struct plx_cache_slot_s *cache;
    size_t cache_capacity;
    uint64_t cache_clock;
};

/*
 * 功能：校验并处理一个本机数据报，精确匹配 topic 后同步执行回调。
 * 入参 plx：已完成订阅且回调有效的上下文。
 * 入参 frame：接收帧缓冲区，不得为空。
 * 入参 frame_len：数据报实际长度，可以大于接收缓冲区以表示截断。
 * 返回值：处理或丢弃一个事件返回 1；帧非法返回 PLX_ERR_PROTO。
 * 备注：消息指针仅在本次同步回调期间有效。
 */
int plx_internal_handle_frame(plx_ctx_t *plx, const uint8_t *frame, size_t frame_len);

/*
 * 功能：初始化所选后端的事件资源。
 * 入参 plx：已分配且 backend_state 为空的上下文。
 * 返回值：成功返回 PLX_OK；资源申请失败返回 PLX_ERR_NOMEM 或 PLX_ERR_IO。
 * 备注：失败时后端须自行释放已经申请的资源。
 */
int plx_backend_init(plx_ctx_t *plx);

/*
 * 功能：释放所选后端的事件资源。
 * 入参 plx：上下文，backend_state 可以为空。
 * 返回值：无。
 * 备注：调用前公共层已退订并关闭 socket，且不存在正常路径上的未完成请求。
 */
void plx_backend_destroy(plx_ctx_t *plx);

/*
 * 功能：检查后端是否仍能接受新的发布、订阅或轮询操作。
 * 入参 plx：已初始化的上下文。
 * 返回值：后端可用返回 PLX_OK；已失效返回 PLX_ERR_IO。
 * 备注：该检查不产生文件系统或 socket 副作用。
 */
int plx_backend_check(plx_ctx_t *plx);

/*
 * 功能：把已绑定的订阅 socket 注册到所选后端。
 * 入参 plx：已完成目录创建和 bind 的上下文。
 * 返回值：成功返回 PLX_OK；注册失败返回 PLX_ERR_IO。
 * 备注：io_uring 后端在 plx_poll 内提交接收，因此无需持续注册。
 */
int plx_backend_subscribe(plx_ctx_t *plx);

/*
 * 功能：从所选后端移除订阅兴趣。
 * 入参 plx：仍处于已订阅状态的上下文。
 * 返回值：成功返回 PLX_OK；后端清理失败返回 PLX_ERR_IO。
 * 备注：公共层随后继续删除端点并关闭 socket。
 */
int plx_backend_unsubscribe(plx_ctx_t *plx);

/*
 * 功能：向一个本机端点发送完整数据报，并阻塞等待发送路径完成。
 * 入参 plx：已持有有效 socket 的上下文。
 * 入参 address：目标 AF_UNIX 端点地址。
 * 入参 frame：完整发送帧。
 * 入参 frame_len：发送帧长度。
 * 返回值：成功或端点已消失返回 PLX_OK；其他发送失败返回 PLX_ERR_IO。
 * 备注：返回前不再使用 frame 和 address，调用方可以立即复用其存储。
 */
int plx_backend_send(plx_ctx_t *plx, const struct sockaddr_un *address,
                     const uint8_t *frame, size_t frame_len);

/*
 * 功能：等待并同步处理一个本机订阅事件。
 * 入参 plx：已完成公共参数和订阅状态检查的上下文。
 * 入参 timeout_ms：大于 0 为有限等待，0 为立即检查，-1 为持续等待。
 * 返回值：处理一个事件返回 1；超时返回 0；失败返回 PLX_ERR_* 负数。
 * 备注：回调在调用线程中执行，每次调用最多处理一个数据报。
 */
int plx_backend_poll(plx_ctx_t *plx, int timeout_ms);

#endif /* PLEXUS_INTERNAL_H_ */
