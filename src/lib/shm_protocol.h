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
 *   2026-12-09 v7~v9 增加代际与分片锁。
 *   2026-12-22 v10~v12 no-slot 架构、连接位图、独立 doorbell futex 等待字。
 *   2026-12-25 v13 4 槽 SeqLock 池 + ctrl 单原子字 + 严格 cache line 隔离 +
 *               默认 direct 门铃直唤（保留 daemon 合并通知模式可选）。
 *   2026-12-28 v14 仅保留发布者直唤，移除合并通知字段。
 *   2026-12-30 v15 拆分 meta 与 data，独立 owner 和大对象描述符。
 *   2026-12-30 v16 增加订阅登记和 SET 控制报文，使用门铃行预留位。
 *   2026-12-30 v17 增加 SET 写入状态和订阅集合版本。
 *   2026-12-31 v18 独立 SET 槽、网络订阅登记回执和启动发现。
 *   2026-12-31 v19 通配订阅成员列表和目录变化通知。
 *   2026-12-31 v20 允许查询每个订阅登记的初始源版本。
 *   v21 区分显式初始化与订阅自动映射，退订释放自动映射。
 *   v22 小载荷分档与按需路由。
 *   v23 自动初始化固定消息长度，微型状态内联，按页共享映射。
 *   v24 共享名称池、按代际绑定目录和轻量客户端引用。
 *   v25 微型状态压缩到 256 B，镜像、大对象和连接通知按需扩展。
 *   v26 按需增长连接表、分段订阅位图和 SET 确认集合。
 *   v27 保留默认直接唤醒，高扇出 PUB 可按连接数合并通知。
 *   v28 本机目录项缩至 64 B，网络登记起点按需分配。
 *   v29 1 至 8 B 状态采用 192 B 四槽布局，槽顺序锁同时记录提交版本。
 */
#ifndef PLEXUS_SHM_PROTOCOL_H_
#define PLEXUS_SHM_PROTOCOL_H_

#include "plexus/plexus.h"

#include <stdatomic.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#define PLX_SHM_PROTOCOL_MAGIC UINT32_C(0x504C5841)
#define PLX_SHM_PROTOCOL_VERSION 29u
#define PLX_SHM_SLOT_COUNT 4u
#define PLX_SHM_PAYLOAD_CAPACITY PLX_MAX_PAYLOAD
#define PLX_SHM_PAYLOAD_WORDS (PLX_SHM_PAYLOAD_CAPACITY / sizeof(uint64_t))

/* 连接上限与等待位图：每个控制连接一个 bit，覆盖 daemon 的 4096 个连接槽。 */
#define PLX_SHM_MAX_CONNECTIONS 4096u
#define PLX_SHM_WAITER_WORDS (PLX_SHM_MAX_CONNECTIONS / 64u)

/* Commit word, separate from slot ownership. */
#define PLX_TB_ACTIVE(ctrl) ((uint32_t)((ctrl) & UINT64_C(3)))
#define PLX_TB_VERSION(ctrl) ((ctrl) >> 2u)
#define PLX_TB_VERSION_MAX (UINT64_MAX >> 2u)

#define PLXD_OP_INIT_TOPIC 1u
#define PLXD_OP_WATCH 2u
#define PLXD_OP_MAP 3u
/* 初次写入以 max_size 传实际字节数，回包返回已有或新建的规格。 */
#define PLXD_OP_ENSURE_TOPIC 4u
#define PLXD_MAX_ARENA_BYTES UINT64_C(1073741824)
#define PLXD_CONTROL_TIMEOUT_SEC 3
#define PLXD_SHM_NAME_FORMAT "/plx-%lu-arena-v29"
#define PLXD_SOCKET_PATH_FORMAT "/tmp/plx-%lu-daemon-v29.sock"
#define PLXD_LOCK_PATH_FORMAT "/tmp/plx-%lu-daemon-v29.lock"

enum {
    PLX_SHM_RING_READY = 1
};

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
    uint64_t connection_id;
    uint64_t meta_index;
    union {
        uint64_t watch_slot;
        uint64_t topic_size; /* ENSURE 复用 WATCH 的返回字段，保持原有布局。 */
    };
} plxd_init_response_t;

/* SET_BEGIN 单向提交。共享状态为连接号 + 1、daemon 持有或上次结果 (<= 0)。 */
#define PLXD_SET_INFLIGHT ((int32_t)PLX_SHM_MAX_CONNECTIONS + 1)
/* 原子读取同一时刻的成员版本、本机订阅数和远端节点数。 */
#define PLXD_SET_LOCAL(m) ((unsigned)((m) & UINT64_C(0xfffff)))
#define PLXD_SET_REMOTE(m) ((unsigned)(((m) >> 20u) & UINT64_C(0xff)))
#define PLXD_SET_EPOCH(m) ((m) >> 28u)
#define PLXD_SET_MAGIC UINT32_C(0x504C5853)
enum plxd_set_op {
    PLXD_SUB_ADD = 1, PLXD_SUB_REMOVE, PLXD_SET_BEGIN, PLXD_SET_READ, PLXD_SET_ACK,
    PLXD_SUB_LIST, PLXD_SUB_ORIGIN, PLXD_ROUTE_RELEASE, PLXD_NOTIFY
};

/* The daemon holds a reference to each binding for this connection. The
 * index identifies a stable topic name in the shared metadata table. */
typedef struct plxd_match_s {
    uint32_t index, size;
    uint64_t cursor, revision;
} plxd_match_t;
#define PLXD_MATCH_BATCH (PLX_MAX_PAYLOAD / sizeof(plxd_match_t))

typedef struct plxd_set_request_s {
    uint32_t magic, version, op, index, slot, len;
    uint64_t id, members;
} plxd_set_request_t;

typedef struct plxd_set_reply_s {
    int32_t status;
    uint32_t len;
    uint64_t id;
    uint64_t revision; /* SUB_ADD mirror revision or SUB_LIST directory revision */
    uint8_t data[PLX_MAX_PAYLOAD];
} plxd_set_reply_t;

#define PLXD_SET_REQUEST_SIZE sizeof(plxd_set_request_t)
#define PLXD_SET_REPLY_SIZE offsetof(plxd_set_reply_t, data)

/* Small slots inline one word. Regular slots keep a cache-aligned
 * payload at byte 64. Shared slot state is validated by seq and ctrl. */
typedef struct plx_shm_slot_s {
    /* Odd while incomplete. An even value is the committed version << 1.
     * Versions are never reused, even after a preempted or failed write. */
    _Atomic uint64_t seq, stamp_ns, inline_data;
    _Atomic uint64_t words[];
} plx_shm_slot_t;
#define PLX_FULL_HEADER 64u
#define PLX_PAYLOAD_WORD ((PLX_FULL_HEADER - sizeof(plx_shm_slot_t)) / sizeof(uint64_t))

typedef struct plx_shm_ring_s {
    uint32_t magic, version;
    _Atomic uint32_t state;
    uint32_t mapping_size;
    uint16_t header_size, payload_capacity;
    uint8_t capacity, mirror;
    uint16_t reserved;
    uint64_t topic_hash;
    _Atomic uint64_t generation;
    _Atomic uint64_t publish_count, busy, pub_seq;

    /* 每个区域以 64 B 对齐，ctrl 位于第二条缓存行。 */
    _Atomic uint64_t ctrl;
    _Atomic uint16_t owner[PLX_SHM_SLOT_COUNT];
    union {
        _Atomic uint32_t lengths[PLX_SHM_SLOT_COUNT];
        struct {
            _Atomic uint8_t lengths[PLX_SHM_SLOT_COUNT];
            _Alignas(4) uint8_t set[12];
        } tiny;
    };
} plx_shm_ring_t;

/* memfd 中的独立通知表。索引与 daemon 目录一致。 */
typedef struct plx_meta_s {

    /* The final PLX_SHM_MAX_CONNECTIONS rows are connection bells.
     * Their generation and wake fields can hold the watch state instead. */
    _Alignas(64) _Atomic uint32_t doorbell;
    _Atomic int32_t set_state;
    _Atomic uint64_t segments;
    _Atomic uint64_t set_members;
    union {
        _Atomic uint64_t generation;
        _Atomic uint64_t watch_revision;
    };
    union {
        _Atomic uint64_t wake_calls;
        _Atomic uint64_t indexed;
    };
    uint32_t index, name_offset;
    _Atomic uint32_t fixed_length; /* 0 表示变长，否则为首次长度 + 1，含空消息。 */
    uint32_t discovery_ms;
    uint16_t notify_threshold;
    _Atomic uint16_t notify_clients;
    _Atomic uint32_t notify_queued;
} plx_meta_t;

#define PLXD_META_COUNT 65536u
/* Extra notification entries have no data ring. They wake a client even
 * when its pattern did not match any concrete topic at registration. */
#define PLXD_WATCH_INDEX(id) (PLXD_META_COUNT + (id))
#define PLXD_TABLE_BYTES ((PLXD_META_COUNT + PLX_SHM_MAX_CONNECTIONS) * sizeof(plx_meta_t))
/* Four sparse name classes. Offsets, unlike pointers, are valid in every process. */
#define PLXD_NAME_BYTES (PLXD_META_COUNT * (8u + 16u + 32u + PLX_MAX_TOPIC + 1u))
typedef struct plx_origin_s {
    _Atomic uint64_t version, boot, age_ns;
} plx_origin_t;

/* A mirror, a large local mapping and a connection doorbell are disjoint.
 * Ordinary local values never touch the extension pages. */
typedef union plx_extension_u {
    plx_origin_t origin[PLX_SHM_SLOT_COUNT];
    _Atomic uint64_t dirty[PLXD_META_COUNT / (64u * 64u)];
} plx_extension_t;
/* Only network topics need a registration receipt. Keep these dense
 * and separate from both ordinary directory rows and per-slot origins. */
typedef struct plx_receipt_s {
    _Atomic uint64_t revision, boot, floor;
    _Atomic uint32_t ack;
} plx_receipt_t;
#define PLXD_RECEIPT_OFFSET(i) (PLXD_TABLE_BYTES + PLXD_NAME_BYTES + (i) * sizeof(plx_receipt_t))
#define PLXD_EXT_OFFSET(i) (PLXD_RECEIPT_OFFSET(PLXD_META_COUNT) + (i) * sizeof(plx_extension_t))
/* Store each 64-connection segment as a separate sparse plane. Common
 * low fanout touches only 24 B per topic. Pins exist only for large data. */
typedef struct plx_segment_s {
    _Atomic uint64_t waiters, subscribers, pending;
} plx_segment_t;
typedef struct plx_pins_s {
    _Atomic uint64_t readers[PLX_SHM_SLOT_COUNT][PLX_SHM_WAITER_WORDS];
} plx_pins_t;
#define PLXD_ROWS (PLXD_META_COUNT + PLX_SHM_MAX_CONNECTIONS)
#define PLXD_SEG_OFFSET(i,w) (PLXD_EXT_OFFSET(PLXD_ROWS) + ((w) * PLXD_ROWS + (i)) * sizeof(plx_segment_t))
#define PLXD_PIN_OFFSET(i) (PLXD_SEG_OFFSET(0u, PLX_SHM_WAITER_WORDS) + (i) * sizeof(plx_pins_t))
#define PLXD_META_BYTES PLXD_PIN_OFFSET(PLXD_META_COUNT)
_Static_assert(PLX_SHM_WAITER_WORDS <= 64u, "segment index");

static inline plx_segment_t *plx_segment(const plx_meta_t *meta, unsigned w)
{
    return (plx_segment_t *)((uint8_t *)(meta - meta->index) + PLXD_SEG_OFFSET(meta->index, w));
}

static inline plx_pins_t *plx_pins(plx_meta_t *meta)
{
    return (plx_pins_t *)((uint8_t *)(meta - meta->index) + PLXD_PIN_OFFSET(meta->index));
}

static inline plx_receipt_t *plx_receipt(plx_meta_t *meta)
{
    return (plx_receipt_t *)((uint8_t *)(meta - meta->index) + PLXD_RECEIPT_OFFSET(meta->index));
}

static inline plx_extension_t *plx_extension(plx_meta_t *meta)
{
    return (plx_extension_t *)((uint8_t *)(meta - meta->index) + PLXD_EXT_OFFSET(meta->index));
}

static inline char *plx_names(plx_meta_t *meta)
{
    return (char *)meta + PLXD_TABLE_BYTES;
}

static inline const char *plx_name(plx_meta_t *meta, unsigned index)
{
    uint32_t off = meta[index].name_offset;
    return off <= PLXD_NAME_BYTES - (PLX_MAX_TOPIC + 1u) ? plx_names(meta) + off : "";
}
/* Notification-only entries never pin payloads. One bit covers 64 indices. */
#define PLX_GROUPS (PLXD_META_COUNT / 64u)
#define PLX_DIRTY_WORDS (PLX_GROUPS / 64u)
static inline _Atomic uint64_t *plx_dirty_word(plx_meta_t *bell, unsigned word)
{
    return &plx_extension(bell)->dirty[word];
}

static inline void plx_mark_dirty(plx_meta_t *meta, unsigned index)
{
    const unsigned group = index / 64u;
    for (uint64_t used = atomic_load(&meta[index].segments); used; used &= used - 1u) {
        unsigned w = __builtin_ctzll(used);
        uint64_t clients = atomic_load(&plx_segment(meta + index, w)->subscribers);
        while (clients) {
            unsigned id = w * 64u + __builtin_ctzll(clients);
            plx_meta_t *bell = &meta[PLXD_WATCH_INDEX(id)];
            if (atomic_load(&bell->indexed)) {
                atomic_fetch_or(plx_dirty_word(bell, group / 64u), UINT64_C(1) << (group % 64u));
            }
            clients &= clients - 1u;
        }
    }
}

/* Caller owns idx and has already committed the slot contents. */
static inline void plx_shm_advance(plx_shm_ring_t *ring, uint32_t idx, uint64_t my_version)
{
    uint64_t ctrl = atomic_load_explicit(&ring->ctrl, memory_order_acquire);
    uint64_t next_ctrl = (my_version << 2u) | idx;

    while (my_version > PLX_TB_VERSION(ctrl)) {
        if (atomic_compare_exchange_weak_explicit(&ring->ctrl, &ctrl, next_ctrl,
                memory_order_seq_cst, memory_order_acquire)) {
            break;
        }
    }
}

#define PLX_SHM_MIN_REGION_SIZE \
    ((size_t)17088u) /* 保留 v14 调用方的最小申请大小。 */
typedef struct plx_set_slot_s {
    _Atomic uint32_t len;
    uint8_t data[];
} plx_set_slot_t;

#define PLX_TINY_BYTES 192u
#define PLX_REGULAR_HEADER 128u
#define PLX_SHM_SET_OFFSET (PLX_REGULAR_HEADER + PLX_SHM_SLOT_COUNT * (PLX_FULL_HEADER + PLX_MAX_PAYLOAD))
#define PLX_SHM_REGION_BYTES (PLX_SHM_SET_OFFSET + sizeof(plx_set_slot_t) + PLX_MAX_PAYLOAD)
_Static_assert(sizeof(plx_shm_slot_t) == 24u, "slot header");

/* 区域规格只决定内存布局，实际写入长度另行校验。 */
static inline uint64_t plx_write_size(uint64_t len)
{
    if (len <= 8u) {
        return len ? len : 1u;
    }
    if (len <= 256u) {
        return len <= 64u ? 64u : 256u;
    }
    if (len <= 512u) {
        return 512u;
    }
    if (len <= 1152u) {
        return 1152u;
    }
    return len <= 2048u ? 2048u : 65536u;
}

static inline bool plx_length_matches(uint32_t fixed, size_t len)
{
    return !fixed || len == fixed - 1u;
}

static inline bool plx_small(uint64_t size)
{
    return (size && size <= 8u) || size == 64u || size == 256u || size == 512u || size == 1152u || size == 2048u;
}

static inline uint32_t plx_payload_limit(uint64_t size)
{
    return plx_small(size) ? (uint32_t)size : PLX_MAX_PAYLOAD;
}

static inline size_t plx_ring_bytes(uint64_t size)
{
    if (size && size <= 8u) {
        return sizeof(plx_shm_ring_t) + PLX_SHM_SLOT_COUNT * sizeof(plx_shm_slot_t);
    }
    return PLX_REGULAR_HEADER + PLX_SHM_SLOT_COUNT * PLX_FULL_HEADER +
           sizeof(plx_set_slot_t) + (PLX_SHM_SLOT_COUNT + 1u) * plx_payload_limit(size);
}

/* 同页内按区域大小排列，最后一项吸收不足一个区域的页尾。 */
static inline size_t plx_subpage_bytes(uint64_t size)
{
    if (!plx_small(size) || size > 256u) {
        return 0u;
    }
    return size <= 8u ? PLX_TINY_BYTES : size <= 64u ? 1024u : 2048u;
}

static inline size_t plx_subpage_span(size_t unit, size_t within, size_t page)
{
    size_t left = page - within;
    return left < 2u * unit ? left : unit;
}

static inline uint32_t plx_slot_length(const plx_shm_ring_t *ring, unsigned index)
{
    if (ring->payload_capacity <= 8u) {
        return atomic_load_explicit(&ring->tiny.lengths[index], memory_order_relaxed);
    }
    return atomic_load_explicit(&ring->lengths[index], memory_order_relaxed);
}

static inline plx_shm_slot_t *plx_slot(plx_shm_ring_t *ring, size_t index)
{
    size_t stride = ring->payload_capacity <= 8u ? sizeof(plx_shm_slot_t) : PLX_FULL_HEADER + ring->payload_capacity;
    return (plx_shm_slot_t *)((uint8_t *)ring + ring->header_size + index * stride);
}

static inline plx_set_slot_t *plx_shm_set_slot(plx_shm_ring_t *ring)
{
    /* 微型状态仍保留独立 SET 槽，不覆盖 PUB 快照。 */
    if (ring->payload_capacity <= 8u) {
        return (plx_set_slot_t *)(void *)ring->tiny.set;
    }
    return (plx_set_slot_t *)plx_slot(ring, PLX_SHM_SLOT_COUNT);
}

/* 调用方先以 seq_cst 递增门铃，再检查是否存在已登记的等待者。 */
static inline bool plx_shm_has_waiters(const plx_meta_t *ring)
{
    size_t index = 0u;
    bool found = false;

    for (uint64_t used = atomic_load(&ring->segments); used; used &= used - 1u) {
        index = __builtin_ctzll(used);
        if (atomic_load_explicit(&plx_segment(ring, index)->waiters, memory_order_seq_cst) != 0u) {
            found = true;
            break;
        }
    }
    return found;
}

_Static_assert(sizeof(plx_shm_ring_t) == 96u, "ring prefix");
_Static_assert(sizeof(plx_shm_ring_t) + PLX_SHM_SLOT_COUNT * sizeof(plx_shm_slot_t) == PLX_TINY_BYTES,
               "tiny region");
_Static_assert(sizeof(((plx_shm_ring_t *)0)->tiny.set) >= sizeof(plx_set_slot_t) + 8u, "tiny SET slot");
_Static_assert(PLX_MAX_PAYLOAD <= UINT16_MAX && PLX_SHM_SLOT_COUNT <= UINT8_MAX, "header field widths");
_Static_assert(PLX_TB_VERSION_MAX <= (UINT64_MAX >> 1u), "sequence encodes every version");
_Static_assert(offsetof(plx_shm_ring_t, ctrl) == 64u, "control line");
_Static_assert((offsetof(plx_meta_t, doorbell) % 64u) == 0u,
               "doorbell cache-line alignment");
_Static_assert(sizeof(plx_meta_t) == 64u, "compact directory entry");
_Static_assert(PLX_SHM_MAX_CONNECTIONS <= UINT16_MAX, "notification count width");
_Static_assert(PLXD_MAX_ARENA_BYTES <= UINT32_MAX, "single region size width");
_Static_assert(offsetof(plx_shm_ring_t, pub_seq) / 64u != offsetof(plx_shm_ring_t, ctrl) / 64u,
               "ctrl and pub_seq separated");
#endif /* PLEXUS_SHM_PROTOCOL_H_ */
