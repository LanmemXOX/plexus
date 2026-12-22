/*
 * 文件：shm_protocol.h
 * 创建日期：2026-11-13
 * 功能：plexusd 全局共享内存布局与 topic 初始化控制协议。
 * 历史：
 *   2026-11-16 改为只受 arena 大小约束，不再限制全局 topic 数量。
 *   2026-11-24 v3 拆分热点 cache line，按等待状态唤醒并只保存 payload。
 *   2026-12-03 v4 控制面改为进程级长连接，引入 topic 引用计数。
 *   2026-12-03 v5 增加 topic 级 doorbell，消息槽增加写入中标记。
 *   2026-12-03 v6 增加 topic 通知统计，daemon 自适应通知窗口。
 *   2026-12-09 v7 增加订阅者 owner token 存活检测与死槽回收。
 *   2026-12-09 v8 增加 topic 区域代际，客户端拒绝复用后的陈旧映射。
 *   2026-12-09 v9 订阅槽注册改为按 topic 分片 fcntl 锁。
 *   2026-12-09 暂停死订阅者 /proc 硬扫描回收，保留 owner_token 元数据。
 *   2026-12-22 v10 移除共享订阅槽表：读游标改为进程本地，订阅数不再受槽位限制。
 *   2026-12-22 v11 等待者改为每 topic 连接位图；发布区分预留/已提交位置，
 *               消息槽使用带 owner 的独占 claim，payload 按 64 位原子字读写。
 *   2026-11-26 补齐头文件保护尾注释。
 */
#ifndef PLEXUS_SHM_PROTOCOL_H
#define PLEXUS_SHM_PROTOCOL_H

#include "plexus/plexus.h"

#include <stdatomic.h>
#include <stddef.h>
#include <stdint.h>

#define PLX_SHM_PROTOCOL_MAGIC UINT32_C(0x504C5841)
#define PLX_SHM_PROTOCOL_VERSION 12u
#define PLX_SHM_MIN_SLOTS 2u
#define PLX_SHM_PAYLOAD_CAPACITY PLX_MAX_PAYLOAD
#define PLX_SHM_PAYLOAD_WORDS (PLX_SHM_PAYLOAD_CAPACITY / sizeof(uint64_t))

/* 连接上限与等待位图：每个控制连接一个 bit，覆盖 daemon 的 256 个连接槽。 */
#define PLX_SHM_MAX_CONNECTIONS 256u
#define PLX_SHM_WAITER_WORDS (PLX_SHM_MAX_CONNECTIONS / 64u)

/*
 * 消息槽 claim 位域：
 *   bit 63      WRITING，写者独占该槽期间置位；
 *   bit 48..55  owner，写者连接 ID（0..255）；
 *   bit 0..47   position + 1，0 表示槽从未写入或已被回收。
 * 提交态即清 WRITING；读者只接受“WRITING 清且 position 匹配”的槽。
 */
#define PLX_SHM_CLAIM_WRITING (UINT64_C(1) << 63)
#define PLX_SHM_CLAIM_POS_BITS 48u
#define PLX_SHM_CLAIM_POS_MASK ((UINT64_C(1) << PLX_SHM_CLAIM_POS_BITS) - 1u)
#define PLX_SHM_CLAIM_OWNER_SHIFT 48u
#define PLX_SHM_CLAIM_OWNER_MASK (UINT64_C(0xFF) << PLX_SHM_CLAIM_OWNER_SHIFT)

#define PLXD_OP_INIT_TOPIC 1u
#define PLXD_MAX_ARENA_BYTES UINT64_C(1073741824)
#define PLXD_CONTROL_TIMEOUT_SEC 3
#define PLXD_SHM_NAME_FORMAT "/plx-%lu-arena-v12"
#define PLXD_SOCKET_PATH_FORMAT "/tmp/plx-%lu-daemon-v12.sock"
#define PLXD_LOCK_PATH_FORMAT "/tmp/plx-%lu-daemon-v12.lock"

/* 全局 arena 保留第一页作为头，topic 区域从后续页边界开始。 */
typedef struct plxd_arena_header_s {
    uint32_t magic;
    uint32_t version;
    uint32_t header_size;
    uint32_t page_size;
    uint64_t mapped_size;
    uint64_t max_size;
    uint64_t topic_count;
    uint64_t reserved;
} plxd_arena_header_t;

typedef struct plxd_init_request_s {
    uint32_t magic;
    uint32_t version;
    uint32_t request_size;
    uint32_t operation;
    uint64_t max_size;
    char topic[PLX_MAX_TOPIC + 1u];
} plxd_init_request_t;

typedef struct plxd_init_response_s {
    uint32_t magic;
    uint32_t version;
    uint32_t response_size;
    int32_t status;
    uint64_t offset;
    uint64_t region_size;
    uint64_t capacity;
    uint64_t connection_id; /* daemon 分配的控制连接 ID，用于等待位图与槽 owner */
} plxd_init_response_t;

/* 订阅者读游标不再进入共享内存：每个订阅在进程本地维护，见 backend_shm.c。 */

/* 订阅者所属 topic 由 ring 唯一确定，消息槽无需重复保存 topic。 */
typedef struct plx_shm_slot_s {
    _Atomic uint64_t claim;
    _Atomic uint32_t payload_len;
    uint32_t reserved;
    /* payload 按 64 位原子字读写，避免与并发写者的 memcpy 形成数据竞争。 */
    _Atomic uint64_t payload[PLX_SHM_PAYLOAD_WORDS];
} plx_shm_slot_t;

/* 成员对齐约束传导到整个 ring，使 (ring + 1) 保持 64 字节对齐。 */
typedef struct plx_shm_ring_s {
    uint32_t magic;
    uint32_t version;
    uint32_t header_size;
    _Atomic uint32_t state;
    uint32_t capacity;
    uint32_t payload_capacity;
    uint32_t reserved;
    uint64_t mapping_size;
    uint64_t topic_hash;
    char topic[PLX_MAX_TOPIC + 1u];
    uint8_t reserved_topic[7];
    _Alignas(64) _Atomic uint64_t reserve_pos;   /* 最新预留位置（未提交） */
    _Atomic uint64_t committed_pos;              /* 最新已提交位置 + 1 */
    _Atomic uint64_t wake_seq;                   /* topic 级门铃序号 */
    _Atomic uint64_t notify_count;               /* daemon 观察到 dirty 且有等待者的次数 */
    _Atomic uint64_t wake_calls;                 /* 实际执行的 FUTEX_WAKE 次数 */
    _Atomic uint64_t generation;                 /* 区域复用代际，客户端拒绝陈旧映射 */
    _Atomic uint32_t dirty;                      /* 有新数据待 daemon 通知 */
    _Atomic uint32_t doorbell;                   /* 真正的 futex 等待字：发布与断连兜底都递增它 */
    uint8_t reserved_write[8];
    _Alignas(64) _Atomic uint64_t waiter_bitmap[PLX_SHM_WAITER_WORDS];
    uint8_t reserved_wait[32];
} plx_shm_ring_t;

/* 后续布局修改必须保持槽从 64 字节边界开始，等待字可直接用于 futex。 */
_Static_assert((sizeof(plx_shm_ring_t) % 64u) == 0u,
               "first slot cache-line alignment");
_Static_assert(offsetof(plx_shm_ring_t, reserve_pos) == 128u,
               "reserve_pos cache-line offset");
_Static_assert(offsetof(plx_shm_ring_t, wake_seq) == 144u,
               "publish counter offset");
_Static_assert(offsetof(plx_shm_ring_t, generation) == 168u,
               "generation offset");
_Static_assert(offsetof(plx_shm_ring_t, waiter_bitmap) == 192u,
               "waiter bitmap cache-line offset");
_Static_assert(offsetof(plx_shm_ring_t, doorbell) == 180u,
               "doorbell futex word offset");
_Static_assert(sizeof(plx_shm_slot_t) == 8u + 4u + 4u + PLX_SHM_PAYLOAD_CAPACITY,
               "slot layout");

enum {
    PLX_SHM_RING_READY = 1
};

#endif /* PLEXUS_SHM_PROTOCOL_H */
