/*
 * 创建日期: 2026-11-09
 * 功能: plexusd 全局共享 arena 与固定 topic 区域管理器。
 * 历史:
 *   2026-11-10 按 doc/coding-standards.md 统一单一出口和返回值检查。
 *   2026-11-13 实现按页分配、topic_init 控制协议和 ring 初始化。
 *   2026-11-16 移除全局 topic 数量上限，改为动态记录与哈希索引。
 *   2026-11-26 复用库内 topic 哈希，统一信号和资源名辅助函数并规范返回值判断。
 *   2026-12-03 v4 控制面改为多持久连接，引入 topic 引用计数和逻辑销毁。
 *   2026-12-03 v0.1.4 增加空闲区域链表，逻辑销毁后物理复用 topic 区域。
 *   2026-12-09 移除死订阅者 /proc 硬扫描回收，保留显式释放路径。
 *   2026-12-22 协议 v10：共享订阅槽表移除，改为按存活连接数收敛残留等待者计数。
 *   2026-12-22 协议 v10~v12：no-slot 架构、连接位图、独立 doorbell 等待字。
 *   2026-12-25 协议 v13：固定 4 槽 SeqLock 池，默认 direct 直唤，保留 daemon 可选模式。
 *   2026-12-28 按新版 doc/coding-standards.md 统一单一出口、释放置空、变量声明与返回值检查。
 */
#define _GNU_SOURCE
#include "lib/internal.h"
#include "lib/shm_protocol.h"

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <linux/futex.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/types.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>

#define PLXD_PATH_SIZE 128u
#define PLXD_LISTEN_BACKLOG 16
#define PLXD_MAX_CLIENTS 256u
#define PLXD_MAX_CLIENT_TOPICS 1024u
#define PLXD_INDEX_TOMBSTONE SIZE_MAX
#define PLXD_NOTIFY_INTERVAL_NS 200000L
#define PLXD_ADAPTIVE_LOW_NS 50000L
#define PLXD_ADAPTIVE_LOW_WAITERS 32u
#define PLXD_STATS_INTERVAL_NS 5000000000L
#define PLXD_DIRECT_IDLE_SEC 5

enum {
    PLXD_NOTIFY_DIRECT = 0,
    PLXD_NOTIFY_ADAPTIVE = 1,
    PLXD_NOTIFY_IMMEDIATE = 2,
    PLXD_NOTIFY_SPIN = 3,
    PLXD_NOTIFY_TIMED = 4
};

static int s_plxd_notify_mode = PLXD_NOTIFY_DIRECT;
static long s_plxd_notify_interval_ns = PLXD_NOTIFY_INTERVAL_NS;
static uint64_t s_plxd_total_waiters = 0u;
static uint64_t s_plxd_generation = 0u;
static uint64_t s_plxd_notify_scans = 0u;
static uint64_t s_plxd_notify_wakes = 0u;
static uint64_t s_plxd_notify_ns = 0u;
static uint64_t s_plxd_last_stats_ns = 0u;
static uint64_t s_plxd_reclaimed_slots = 0u;
static bool s_plxd_notify_debug = false;

static uint64_t plxd_monotonic_ns(void);
static uint32_t plxd_waiter_total(const plx_shm_ring_t *ring);

typedef struct plxd_free_block_s {
    uint64_t offset;
    uint64_t size;
    struct plxd_free_block_s *next;
} plxd_free_block_t;

typedef struct plxd_topic_record_s {
    char topic[PLX_MAX_TOPIC + 1u];
    uint64_t requested_size;
    uint64_t offset;
    uint64_t region_size;
    uint64_t capacity;
    size_t refcount;
    bool active;
} plxd_topic_record_t;

typedef struct plxd_client_s {
    int fd;
    uid_t uid;
    pid_t pid;
    uint32_t connection_id; /* 客户端槽下标，即共享内存等待位图与槽 owner 使用的连接 ID */
    size_t topic_count;
    size_t topics[PLXD_MAX_CLIENT_TOPICS];
} plxd_client_t;

typedef struct plxd_state_s {
    int lock_fd;
    int arena_fd;
    int listen_fd;
    size_t page_size;
    uint64_t arena_used;
    uint64_t mapped_size;
    plxd_arena_header_t *mapping;
    plxd_topic_record_t *topics;
    size_t topic_count;
    size_t active_topic_count;
    size_t topic_capacity;
    size_t *topic_index;
    size_t topic_index_capacity;
    size_t topic_index_tombstones;
    plxd_free_block_t *free_blocks;
    plxd_client_t clients[PLXD_MAX_CLIENTS];
    char arena_name[64];
    char socket_path[PLXD_PATH_SIZE];
    char lock_path[PLXD_PATH_SIZE];
} plxd_state_t;

static volatile sig_atomic_t s_plxd_stop = 0;

/* 信号处理函数只设置退出标志。 */
static void plxd_handle_signal(int signal_number)
{
    (void)signal_number;
    s_plxd_stop = 1;
}

/* 按给定格式生成当前用户的 daemon 资源名。 */
static int plxd_format_name(char *buf, size_t size, const char *format)
{
    unsigned long uid = (unsigned long)getuid();
    int written = 0;
    int result = PLX_OK;

    written = snprintf(buf, size, format, uid);
    if (written < 0 || (size_t)written >= size) {
        result = PLX_ERR_IO;
    }
    return result;
}

/* 格式化当前用户的 daemon 资源名称。 */
static int plxd_format_paths(plxd_state_t *state)
{
    int result = PLX_OK;

    result = plxd_format_name(state->arena_name, sizeof(state->arena_name),
                              PLXD_SHM_NAME_FORMAT);
    if (result != PLX_OK) {
        goto out;
    }
    result = plxd_format_name(state->socket_path, sizeof(state->socket_path),
                              PLXD_SOCKET_PATH_FORMAT);
    if (result != PLX_OK) {
        goto out;
    }
    result = plxd_format_name(state->lock_path, sizeof(state->lock_path),
                              PLXD_LOCK_PATH_FORMAT);

out:
    return result;
}

/* 计算固定 topic 区域的页对齐大小；v13 固定为 4 槽 SeqLock 布局。 */
static int plxd_region_layout(size_t max_size, size_t page_size,
                              uint64_t *region_size, uint64_t *capacity)
{
    size_t minimum = sizeof(plx_shm_ring_t) +
                     ((size_t)PLX_SHM_SLOT_COUNT * sizeof(plx_shm_slot_t));
    size_t remainder = 0u;
    size_t rounded = 0u;
    int result = PLX_OK;

    if (max_size < minimum || max_size > PLXD_MAX_ARENA_BYTES) {
        result = max_size < minimum ? PLX_ERR_INVAL : PLX_ERR_NOMEM;
        goto out;
    }
    remainder = max_size % page_size;
    rounded = max_size;
    if (remainder != 0u) {
        if (rounded > SIZE_MAX - (page_size - remainder)) {
            result = PLX_ERR_NOMEM;
            goto out;
        }
        rounded += page_size - remainder;
    }
    if (rounded > PLXD_MAX_ARENA_BYTES) {
        result = PLX_ERR_NOMEM;
        goto out;
    }
    *region_size = rounded;
    *capacity = PLX_SHM_SLOT_COUNT;

out:
    return result;
}

/* 在开放寻址索引中查找 topic 记录编号；返回值 0 表示未找到。 */
static size_t plxd_topic_index_lookup(const plxd_state_t *state,
                                      const char *topic, uint64_t hash)
{
    size_t bucket = 0u;
    size_t entry = 0u;
    size_t result = 0u;

    if (state->topic_index == NULL || state->topic_index_capacity == 0u) {
        goto out;
    }
    bucket = (size_t)(hash % (uint64_t)state->topic_index_capacity);
    while (state->topic_index[bucket] != 0u) {
        entry = state->topic_index[bucket];
        if (entry != PLXD_INDEX_TOMBSTONE) {
            if (state->topics[entry - 1u].active &&
                strcmp(state->topics[entry - 1u].topic, topic) == 0) {
                result = entry;
                goto out;
            }
        }
        bucket++;
        if (bucket == state->topic_index_capacity) {
            bucket = 0u;
        }
    }

out:
    return result;
}

/* 把 topic 记录编号写入开放寻址索引，优先复用墓碑。 */
static void plxd_topic_index_insert(plxd_state_t *state, size_t record_index,
                                    uint64_t hash)
{
    size_t bucket = 0u;
    size_t first_tombstone = PLXD_INDEX_TOMBSTONE;

    bucket = (size_t)(hash % (uint64_t)state->topic_index_capacity);
    while (state->topic_index[bucket] != 0u) {
        if (state->topic_index[bucket] == PLXD_INDEX_TOMBSTONE &&
            first_tombstone == PLXD_INDEX_TOMBSTONE) {
            first_tombstone = bucket;
        }
        bucket++;
        if (bucket == state->topic_index_capacity) {
            bucket = 0u;
        }
    }
    if (first_tombstone != PLXD_INDEX_TOMBSTONE) {
        bucket = first_tombstone;
        if (state->topic_index_tombstones > 0u) {
            state->topic_index_tombstones--;
        }
    }
    state->topic_index[bucket] = record_index + 1u;
}

/* 从索引中删除 topic，留下墓碑供后续插入复用。 */
static void plxd_topic_index_delete(plxd_state_t *state, const char *topic,
                                    uint64_t hash)
{
    size_t bucket = 0u;
    size_t entry = 0u;

    if (state->topic_index == NULL || state->topic_index_capacity == 0u) {
        goto out;
    }
    bucket = (size_t)(hash % (uint64_t)state->topic_index_capacity);
    while (state->topic_index[bucket] != 0u) {
        entry = state->topic_index[bucket];
        if (entry != PLXD_INDEX_TOMBSTONE &&
            state->topics[entry - 1u].active &&
            strcmp(state->topics[entry - 1u].topic, topic) == 0) {
            state->topic_index[bucket] = PLXD_INDEX_TOMBSTONE;
            state->topic_index_tombstones++;
            goto out;
        }
        bucket++;
        if (bucket == state->topic_index_capacity) {
            bucket = 0u;
        }
    }

out:
    return;
}

/* 重建 topic 索引，旧索引在全部记录迁移后释放。 */
static int plxd_topic_index_rebuild(plxd_state_t *state, size_t capacity)
{
    size_t *index = NULL;
    size_t *old_index = NULL;
    size_t position = 0u;
    int result = PLX_OK;

    if (capacity == 0u || capacity > SIZE_MAX / sizeof(*index)) {
        result = PLX_ERR_NOMEM;
        goto out;
    }
    index = calloc(capacity, sizeof(*index));
    if (index == NULL) {
        result = PLX_ERR_NOMEM;
        goto out;
    }
    old_index = state->topic_index;
    state->topic_index = index;
    state->topic_index_capacity = capacity;
    state->topic_index_tombstones = 0u;
    for (position = 0u; position < state->topic_count; position++) {
        if (!state->topics[position].active) {
            continue;
        }
        plxd_topic_index_insert(state, position,
                                plx_internal_topic_hash(state->topics[position].topic));
    }
    free(old_index);
    old_index = NULL;
    index = NULL; /* 索引所有权已转移给 state，避免 out 段重复释放。 */

out:
    free(index);
    index = NULL;
    return result;
}

/* 在追加新记录前保证索引负载（含墓碑）低于 75%。 */
static int plxd_topic_index_prepare(plxd_state_t *state)
{
    size_t capacity = 0u;
    int result = PLX_OK;

    if (state->topic_index_capacity == 0u) {
        capacity = 1024u;
    } else if (state->active_topic_count + state->topic_index_tombstones + 1u >
               (state->topic_index_capacity * 3u) / 4u) {
        if (state->active_topic_count + 1u >
            state->topic_index_capacity / 2u) {
            if (state->topic_index_capacity > SIZE_MAX / 2u) {
                result = PLX_ERR_NOMEM;
                goto out;
            }
            capacity = state->topic_index_capacity * 2u;
        } else {
            capacity = state->topic_index_capacity;
        }
    }
    if (capacity != 0u) {
        result = plxd_topic_index_rebuild(state, capacity);
    }

out:
    return result;
}

/* 按记录容量扩容动态数组；索引与记录数组相互独立。 */
static int plxd_topics_reserve(plxd_state_t *state)
{
    plxd_topic_record_t *grown = NULL;
    size_t capacity = 0u;
    int result = PLX_OK;

    if (state->topic_count < state->topic_capacity) {
        goto out;
    }
    if (state->topic_capacity == 0u) {
        capacity = 1024u;
    } else {
        if (state->topic_capacity > SIZE_MAX / 2u) {
            result = PLX_ERR_NOMEM;
            goto out;
        }
        capacity = state->topic_capacity * 2u;
    }
    if (capacity > SIZE_MAX / sizeof(*grown)) {
        result = PLX_ERR_NOMEM;
        goto out;
    }
    grown = realloc(state->topics, capacity * sizeof(*grown));
    if (grown == NULL) {
        result = PLX_ERR_NOMEM;
        goto out;
    }
    state->topics = grown;
    state->topic_capacity = capacity;

out:
    return result;
}

/* 检查客户端会话是否已经引用某个 topic 记录。 */
static bool plxd_client_has_topic(const plxd_client_t *client,
                                  size_t record_index)
{
    size_t index = 0u;
    bool found = false;

    for (index = 0u; index < client->topic_count; index++) {
        if (client->topics[index] == record_index) {
            found = true;
            break;
        }
    }
    return found;
}

/* 把 topic 记录加入客户端会话；同一 topic 只记录一次。 */
static int plxd_client_add_topic(plxd_client_t *client, size_t record_index)
{
    bool has_topic = false;
    int result = PLX_OK;

    has_topic = plxd_client_has_topic(client, record_index);
    if (has_topic) {
        goto out;
    }
    if (client->topic_count >= PLXD_MAX_CLIENT_TOPICS) {
        result = PLX_ERR_LIMIT;
        goto out;
    }
    client->topics[client->topic_count] = record_index;
    client->topic_count++;

out:
    return result;
}

/* 按 offset 顺序插入空闲块并合并相邻块。 */
static void plxd_free_list_insert(plxd_state_t *state, plxd_free_block_t *block)
{
    plxd_free_block_t *previous = NULL;
    plxd_free_block_t *current = state->free_blocks;

    while (current != NULL && current->offset < block->offset) {
        previous = current;
        current = current->next;
    }
    block->next = current;
    if (previous == NULL) {
        state->free_blocks = block;
    } else {
        previous->next = block;
    }
    if (current != NULL && block->offset + block->size == current->offset) {
        block->size += current->size;
        block->next = current->next;
        free(current);
        current = NULL;
    }
    if (previous != NULL &&
        previous->offset + previous->size == block->offset) {
        previous->size += block->size;
        previous->next = block->next;
        free(block);
        block = NULL;
    }
}

/* 把一个 topic 区域加入空闲链表。 */
static int plxd_free_region(plxd_state_t *state, uint64_t offset, uint64_t size)
{
    plxd_free_block_t *block = NULL;
    int result = PLX_OK;

    if (size == 0u) {
        goto out;
    }
    block = calloc(1u, sizeof(*block));
    if (block == NULL) {
        result = PLX_ERR_NOMEM;
        goto out;
    }
    block->offset = offset;
    block->size = size;
    plxd_free_list_insert(state, block);
    block = NULL;

out:
    free(block);
    block = NULL;
    return result;
}

/* 逻辑销毁 topic：移除索引和记录，并把区域加入空闲链表。 */
static void plxd_topic_destroy(plxd_state_t *state, size_t record_index)
{
    plxd_topic_record_t *record = NULL;
    uint64_t hash = 0u;
    int result = PLX_OK;

    if (record_index >= state->topic_count) {
        goto out;
    }
    record = &state->topics[record_index];
    if (!record->active) {
        goto out;
    }
    hash = plx_internal_topic_hash(record->topic);
    plxd_topic_index_delete(state, record->topic, hash);
    record->active = false;
    record->refcount = 0u;
    record->topic[0] = '\0';
    if (state->active_topic_count > 0u) {
        state->active_topic_count--;
    }
    result = plxd_free_region(state, record->offset, record->region_size);
    if (result != PLX_OK) {
        fprintf(stderr, "plexusd: failed to track freed topic region\n");
    }
    state->mapping->topic_count = (uint64_t)state->active_topic_count;

out:
    return;
}

/* 清除指定连接在全部 active topic 上的等待位；断连必须先清位再复用连接 ID。 */
static void plxd_clear_waiter_bit(plxd_state_t *state, uint32_t connection_id)
{
    plxd_topic_record_t *record = NULL;
    plx_shm_ring_t *ring = NULL;
    uint64_t mask = UINT64_C(1) << (connection_id % 64u);
    size_t word_index = connection_id / 64u;
    size_t index = 0u;

    for (index = 0u; index < state->topic_count; index++) {
        record = &state->topics[index];
        if (!record->active) {
            continue;
        }
        ring = (plx_shm_ring_t *)((uint8_t *)state->mapping + record->offset);
        /* 位已为 0 时不做 RMW，避免断连时对每个 topic 写共享内存。 */
        if ((atomic_load_explicit(&ring->waiter_bitmap[word_index],
                                  memory_order_acquire) & mask) == 0u) {
            continue;
        }
        /* 断连清位无需使用旧位图返回值。 */
        (void)atomic_fetch_and_explicit(&ring->waiter_bitmap[word_index], ~mask,
                                        memory_order_acq_rel);
    }
}

/*
 * 回收指定连接在该 topic 上遗留的槽归属。
 * - 清理 slot_owner == connection_id + 1u 的槽位归属；
 * - 奇数 seq 的半写槽绝不提升为 active；
 * - 偶数 seq 且 version 大于当前 active 版本的槽，补推进为 active，避免消息泄漏。
 */
static void plxd_reclaim_slots(plxd_state_t *state,
                               const plxd_topic_record_t *record,
                               uint32_t connection_id)
{
    plx_shm_ring_t *ring = NULL;
    plx_shm_slot_t *slots = NULL;
    uint64_t ctrl = 0u;
    uint64_t next_ctrl = 0u;
    uint64_t seq = 0u;
    uint64_t ver = 0u;
    uint64_t active_ver = 0u;
    uint64_t best_ver = 0u;
    uint32_t owner_token = connection_id + 1u;
    uint32_t active = 0u;
    uint32_t best_idx = 0u;
    uint32_t index = 0u;
    uint32_t reclaimed = 0u;
    bool has_best = false;
    bool swapped = false;

    ring = (plx_shm_ring_t *)((uint8_t *)state->mapping + record->offset);
    slots = (plx_shm_slot_t *)(ring + 1);
    ctrl = atomic_load_explicit(&ring->ctrl, memory_order_acquire);
    for (;;) {
        active = PLX_TB_ACTIVE(ctrl);
        active_ver = atomic_load_explicit(&slots[active].version,
                                          memory_order_acquire);
        next_ctrl = ctrl;
        best_ver = active_ver;
        best_idx = active;
        has_best = false;
        reclaimed = 0u;
        for (index = 0u; index < PLX_SHM_SLOT_COUNT; index++) {
            if (PLX_TB_OWNER(ctrl, index) != owner_token) {
                continue;
            }
            seq = atomic_load_explicit(&slots[index].seq, memory_order_acquire);
            if ((seq & 1u) == 0u) {
                ver = atomic_load_explicit(&slots[index].version,
                                           memory_order_acquire);
                if (ver > best_ver) {
                    best_ver = ver;
                    best_idx = index;
                    has_best = true;
                }
            }
            next_ctrl = PLX_TB_SET_OWNER(next_ctrl, index, 0u);
            reclaimed++;
        }
        if (reclaimed == 0u) {
            goto out;
        }
        if (has_best) {
            next_ctrl = PLX_TB_SET_ACTIVE(next_ctrl, best_idx);
        }
        next_ctrl = PLX_TB_BUMP_GEN(next_ctrl);
        swapped = atomic_compare_exchange_weak_explicit(&ring->ctrl, &ctrl, next_ctrl,
                memory_order_acq_rel, memory_order_acquire);
        if (swapped == true) {
            s_plxd_reclaimed_slots += (uint64_t)reclaimed;
            goto out;
        }
    }

out:
    return;
}

/* 断连兜底唤醒：发布者可能在切换 active_idx 之后、递增门铃前被杀。 */
static void plxd_wake_topics(plxd_state_t *state, const plxd_client_t *client)
{
    plxd_topic_record_t *record = NULL;
    plx_shm_ring_t *ring = NULL;
    size_t index = 0u;
    size_t record_index = 0u;
    uint64_t waiters = 0u;
    uint32_t armed = 0u;
    long rv = 0;

    for (index = 0u; index < client->topic_count; index++) {
        record_index = client->topics[index];
        if (record_index >= state->topic_count) {
            continue;
        }
        record = &state->topics[record_index];
        if (!record->active) {
            continue;
        }
        ring = (plx_shm_ring_t *)((uint8_t *)state->mapping + record->offset);
        /* 必须先递增 doorbell 再检查 armed/等待者，与读者入睡路径保持 seq_cst 配对。 */
        /* 门铃递增只需顺序一致性副作用，无需旧值。 */
        (void)atomic_fetch_add_explicit(&ring->doorbell, 1u, memory_order_seq_cst);
        armed = atomic_load_explicit(&ring->armed, memory_order_seq_cst);
        waiters = plxd_waiter_total(ring);
        if (ring->notify_mode == PLX_SHM_NOTIFY_DIRECT) {
            if (armed == 0u && waiters == 0u) {
                continue;
            }
            /* 断连兜底清武装标志，无需区分清零前状态。 */
            (void)atomic_exchange_explicit(&ring->armed, 0u, memory_order_acq_rel);
        } else if (waiters == 0u) {
            continue;
        }
        rv = syscall(SYS_futex, (uint32_t *)(void *)&ring->doorbell,
                     FUTEX_WAKE, INT_MAX, NULL, NULL, 0);
        (void)rv; /* 没有等待者时唤醒数为 0，不作为错误。 */
    }
}

/* 释放客户端会话持有的全部 topic 引用。 */
static void plxd_client_release_topics(plxd_state_t *state,
                                       plxd_client_t *client)
{
    plxd_topic_record_t *record = NULL;
    size_t index = 0u;
    size_t record_index = 0u;

    for (index = 0u; index < client->topic_count; index++) {
        record_index = client->topics[index];
        if (record_index >= state->topic_count) {
            continue;
        }
        record = &state->topics[record_index];
        if (!record->active || record->refcount == 0u) {
            continue;
        }
        record->refcount--;
        if (record->refcount == 0u) {
            plxd_topic_destroy(state, record_index);
        }
    }
    client->topic_count = 0u;
}

/* 关闭并清空一个客户端会话。 */
static void plxd_client_clear(plxd_state_t *state, plxd_client_t *client)
{
    plxd_topic_record_t *record = NULL;
    size_t index = 0u;
    size_t record_index = 0u;
    int rv = 0;

    if (client->fd < 0) {
        goto out;
    }
    /* 先回收该连接遗留的写入中 claim，再清等待位，最后才释放 topic 引用与连接 ID。 */
    for (index = 0u; index < client->topic_count; index++) {
        record_index = client->topics[index];
        if (record_index >= state->topic_count) {
            continue;
        }
        record = &state->topics[record_index];
        if (!record->active) {
            continue;
        }
        plxd_reclaim_slots(state, record, client->connection_id);
    }
    plxd_clear_waiter_bit(state, client->connection_id);
    plxd_wake_topics(state, client);
    plxd_client_release_topics(state, client);
    do {
        rv = close(client->fd);
    } while (rv < 0 && errno == EINTR);
    (void)rv; /* 关闭失败也必须清空槽位。 */
    client->fd = -1;
    client->uid = 0u;
    client->pid = 0;
    client->topic_count = 0u;

out:
    return;
}

/* 按精确 topic 在动态记录数组中查找分配记录。 */
static plxd_topic_record_t *plxd_find_topic(plxd_state_t *state,
                                            const char *topic)
{
    plxd_topic_record_t *record = NULL;
    size_t entry = 0u;
    uint64_t hash = 0u;

    hash = plx_internal_topic_hash(topic);
    entry = plxd_topic_index_lookup(state, topic, hash);
    if (entry != 0u) {
        record = &state->topics[entry - 1u];
    }
    return record;
}

/* 扩展 daemon 的全局映射；ftruncate 或 mmap 失败时保留旧映射。 */
static int plxd_extend_arena(plxd_state_t *state, uint64_t new_size)
{
    off_t file_size = 0;
    void *mapping = MAP_FAILED;
    void *old_mapping = NULL;
    uint64_t old_size = 0u;
    int rv = 0;
    int result = PLX_OK;

    if (new_size <= state->mapped_size) {
        goto out;
    }
    if (new_size > PLXD_MAX_ARENA_BYTES || new_size > (uint64_t)INT64_MAX) {
        result = PLX_ERR_NOMEM;
        goto out;
    }
    file_size = (off_t)new_size;
    if (file_size < 0 || (uint64_t)file_size != new_size) {
        result = PLX_ERR_NOMEM;
        goto out;
    }
    do {
        rv = ftruncate(state->arena_fd, file_size);
    } while (rv < 0 && errno == EINTR);
    if (rv < 0) {
        result = PLX_ERR_IO;
        goto out;
    }
    mapping = mmap(NULL, (size_t)new_size, PROT_READ | PROT_WRITE, MAP_SHARED,
                   state->arena_fd, 0);
    if (mapping == MAP_FAILED) {
        result = PLX_ERR_IO;
        goto out;
    }
    old_mapping = state->mapping;
    old_size = state->mapped_size;
    state->mapping = mapping;
    state->mapped_size = new_size;
    state->mapping->mapped_size = new_size;
    if (old_mapping != NULL) {
        rv = munmap(old_mapping, (size_t)old_size);
        (void)rv; /* 新映射已生效，不覆盖成功结果。 */
    }

out:
    return result;
}

/* 从空闲链表或 arena 尾部分配一个页对齐 topic 区域。 */
static int plxd_alloc_region(plxd_state_t *state, uint64_t size,
                             uint64_t *offset)
{
    plxd_free_block_t **link = &state->free_blocks;
    plxd_free_block_t **best = NULL;
    plxd_free_block_t *block = NULL;
    uint64_t end = 0u;
    int result = PLX_OK;

    while (*link != NULL) {
        if ((*link)->size >= size &&
            (best == NULL || (*link)->size < (*best)->size)) {
            best = link;
        }
        link = &(*link)->next;
    }
    if (best != NULL) {
        block = *best;
        *offset = block->offset;
        if (block->size == size) {
            *best = block->next;
            free(block);
            block = NULL;
        } else {
            block->offset += size;
            block->size -= size;
        }
        goto out;
    }
    if (state->arena_used > UINT64_MAX - size) {
        result = PLX_ERR_NOMEM;
        goto out;
    }
    end = state->arena_used + size;
    if (end > PLXD_MAX_ARENA_BYTES) {
        result = PLX_ERR_NOMEM;
        goto out;
    }
    result = plxd_extend_arena(state, end);
    if (result != PLX_OK) {
        goto out;
    }
    *offset = state->arena_used;
    state->arena_used = end;

out:
    return result;
}

/* 在新分配区域初始化 v13 ring 元数据，不接触既有 topic。 */
static void plxd_initialize_ring(plxd_state_t *state,
                                 const plxd_topic_record_t *record)
{
    plx_shm_ring_t *ring = NULL;
    plx_shm_slot_t *slots = NULL;
    uint32_t notify_mode = PLX_SHM_NOTIFY_DIRECT;
    size_t index = 0u;

    if (s_plxd_notify_mode != PLXD_NOTIFY_DIRECT) {
        notify_mode = PLX_SHM_NOTIFY_DAEMON;
    }
    ring = (plx_shm_ring_t *)((uint8_t *)state->mapping + record->offset);
    memset(ring, 0, sizeof(*ring));
    ring->magic = PLX_SHM_PROTOCOL_MAGIC;
    ring->version = PLX_SHM_PROTOCOL_VERSION;
    ring->header_size = sizeof(*ring);
    ring->capacity = PLX_SHM_SLOT_COUNT;
    ring->payload_capacity = PLX_SHM_PAYLOAD_CAPACITY;
    ring->notify_mode = notify_mode;
    ring->mapping_size = record->region_size;
    ring->topic_hash = plx_internal_topic_hash(record->topic);
    memcpy(ring->topic, record->topic, strlen(record->topic) + 1u);
    atomic_init(&ring->state, 0u);
    atomic_init(&ring->ctrl, 0u);
    atomic_init(&ring->pub_seq, 0u);
    atomic_init(&ring->doorbell, 0u);
    atomic_init(&ring->armed, 0u);
    atomic_init(&ring->dirty, 0u);
    atomic_init(&ring->wake_seq, 0u);
    atomic_init(&ring->notify_count, 0u);
    atomic_init(&ring->wake_calls, 0u);
    for (index = 0u; index < PLX_SHM_WAITER_WORDS; index++) {
        atomic_init(&ring->waiter_bitmap[index], 0u);
    }
    s_plxd_generation++;
    if (s_plxd_generation == 0u) {
        s_plxd_generation++;
    }
    atomic_init(&ring->generation, s_plxd_generation);
    slots = (plx_shm_slot_t *)(ring + 1);
    for (index = 0u; index < PLX_SHM_SLOT_COUNT; index++) {
        atomic_init(&slots[index].seq, 0u);
        atomic_init(&slots[index].version, 0u);
        atomic_init(&slots[index].payload_len, 0u);
    }
    atomic_store_explicit(&ring->state, PLX_SHM_RING_READY, memory_order_release);
}

/* 校验请求并执行幂等 topic 分配。 */
static int plxd_allocate_topic(plxd_state_t *state, plxd_client_t *client,
                               const plxd_init_request_t *request,
                               plxd_init_response_t *response)
{
    bool has_topic = false;
    plxd_topic_record_t *record = NULL;
    const void *nul = NULL;
    uint64_t region_size = 0u;
    uint64_t capacity = 0u;
    uint64_t offset = 0u;
    uint64_t hash = 0u;
    size_t topic_len = 0u;
    size_t record_index = 0u;
    size_t index = 0u;
    int result = PLX_OK;

    if (request->magic != PLX_SHM_PROTOCOL_MAGIC ||
        request->version != PLX_SHM_PROTOCOL_VERSION ||
        request->request_size != sizeof(*request) ||
        request->operation != PLXD_OP_INIT_TOPIC ||
        request->max_size == 0u) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    nul = memchr(request->topic, '\0', sizeof(request->topic));
    if (nul == NULL) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    topic_len = strnlen(request->topic, sizeof(request->topic));
    if (topic_len == 0u || topic_len > PLX_MAX_TOPIC) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    for (index = topic_len + 1u; index < sizeof(request->topic); index++) {
        if (request->topic[index] != '\0') {
            result = PLX_ERR_INVAL;
            goto out;
        }
    }
    result = plxd_region_layout((size_t)request->max_size, state->page_size,
                                &region_size, &capacity);
    if (result != PLX_OK) {
        goto out;
    }
    hash = plx_internal_topic_hash(request->topic);
    record = plxd_find_topic(state, request->topic);
    if (record != NULL) {
        if (record->requested_size != request->max_size) {
            result = PLX_ERR_INVAL;
            goto out;
        }
        record_index = (size_t)(record - state->topics);
        has_topic = plxd_client_has_topic(client, record_index);
        if (!has_topic) {
            result = plxd_client_add_topic(client, record_index);
            if (result != PLX_OK) {
                goto out;
            }
            record->refcount++;
        }
        response->offset = record->offset;
        response->region_size = record->region_size;
        response->capacity = record->capacity;
        goto out;
    }
    if (client->topic_count >= PLXD_MAX_CLIENT_TOPICS) {
        result = PLX_ERR_LIMIT;
        goto out;
    }
    record_index = state->topic_count;
    for (index = 0u; index < state->topic_count; index++) {
        if (!state->topics[index].active) {
            record_index = index;
            break;
        }
    }
    if (record_index == state->topic_count) {
        result = plxd_topics_reserve(state);
        if (result != PLX_OK) {
            goto out;
        }
    }
    result = plxd_topic_index_prepare(state);
    if (result != PLX_OK) {
        goto out;
    }
    result = plxd_alloc_region(state, region_size, &offset);
    if (result != PLX_OK) {
        goto out;
    }
    record = &state->topics[record_index];
    memset(record, 0, sizeof(*record));
    memcpy(record->topic, request->topic, topic_len + 1u);
    record->requested_size = request->max_size;
    record->offset = offset;
    record->region_size = region_size;
    record->capacity = capacity;
    record->refcount = 1u;
    record->active = true;
    plxd_initialize_ring(state, record);
    plxd_topic_index_insert(state, record_index, hash);
    if (record_index == state->topic_count) {
        state->topic_count++;
    }
    state->active_topic_count++;
    state->mapping->topic_count = (uint64_t)state->active_topic_count;
    result = plxd_client_add_topic(client, record_index);
    if (result != PLX_OK) {
        plxd_topic_destroy(state, record_index);
        goto out;
    }
    response->offset = record->offset;
    response->region_size = record->region_size;
    response->capacity = record->capacity;

out:
    return result;
}

/* 处理一个控制连接上的单个请求；keep 表示连接是否继续保留。 */
static int plxd_handle_client(plxd_state_t *state, plxd_client_t *client,
                              bool *keep)
{
    plxd_init_request_t request;
    plxd_init_response_t response;
    ssize_t io_size = 0;
    int result = PLX_OK;

    *keep = true;
    memset(&request, 0, sizeof(request));
    memset(&response, 0, sizeof(response));
    response.magic = PLX_SHM_PROTOCOL_MAGIC;
    response.version = PLX_SHM_PROTOCOL_VERSION;
    response.response_size = sizeof(response);
    response.connection_id = client->connection_id;
    do {
        io_size = recv(client->fd, &request, sizeof(request),
                       MSG_TRUNC | MSG_DONTWAIT);
    } while (io_size < 0 && errno == EINTR && !s_plxd_stop);
    if (io_size < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            goto out;
        }
        *keep = false;
        goto out;
    }
    if (io_size == 0) {
        *keep = false;
        goto out;
    }
    if (io_size != (ssize_t)sizeof(request)) {
        response.status = PLX_ERR_INVAL;
    } else {
        result = plxd_allocate_topic(state, client, &request, &response);
        response.status = result;
    }
    do {
        io_size = send(client->fd, &response, sizeof(response), MSG_NOSIGNAL);
    } while (io_size < 0 && errno == EINTR && !s_plxd_stop);
    if (io_size != (ssize_t)sizeof(response)) {
        fprintf(stderr, "plexusd: failed to send control response\n");
        *keep = false;
    }

out:
    return result;
}

/* 查找空闲客户端槽。 */
static plxd_client_t *plxd_client_find_free(plxd_state_t *state)
{
    plxd_client_t *client = NULL;
    size_t index = 0u;

    for (index = 0u; index < PLXD_MAX_CLIENTS; index++) {
        if (state->clients[index].fd < 0) {
            client = &state->clients[index];
            break;
        }
    }
    return client;
}

/* 接受一个新控制连接并登记 peer credentials。 */
static int plxd_client_accept(plxd_state_t *state, int fd)
{
    struct ucred cred;
    uid_t my_uid = 0;
    struct timeval timeout;
    socklen_t cred_len = sizeof(cred);
    plxd_client_t *client = NULL;
    int rv = 0;
    int result = PLX_OK;

    memset(&cred, 0, sizeof(cred));
    memset(&timeout, 0, sizeof(timeout));
    rv = getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &cred, &cred_len);
    my_uid = getuid();
    if (rv < 0 || cred_len != sizeof(cred) || cred.uid != my_uid) {
        result = PLX_ERR_INVAL;
        goto close_fail;
    }
    client = plxd_client_find_free(state);
    if (client == NULL) {
        result = PLX_ERR_LIMIT;
        goto close_fail;
    }
    timeout.tv_sec = PLXD_CONTROL_TIMEOUT_SEC;
    rv = setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
    if (rv < 0) {
        result = PLX_ERR_IO;
        goto close_fail;
    }
    client->fd = fd;
    client->uid = cred.uid;
    client->pid = cred.pid;
    client->connection_id = (uint32_t)(client - state->clients);
    client->topic_count = 0u;
    goto out;

close_fail:
    do {
        rv = close(fd);
    } while (rv < 0 && errno == EINTR);
    (void)rv; /* 拒绝路径不再报告关闭错误。 */
out:
    return result;
}

/* 读取通知模式环境变量；未配置时保持 direct 直唤默认值。 */
static void plxd_load_notify_config(void)
{
    const char *mode = getenv("PLXD_NOTIFY_MODE");
    const char *interval = getenv("PLXD_NOTIFY_INTERVAL_US");
    const char *mode_name = "direct";
    char *end = NULL;
    long value = 0;

    s_plxd_notify_mode = PLXD_NOTIFY_DIRECT;
    if (mode != NULL) {
        if (strcmp(mode, "adaptive") == 0) {
            s_plxd_notify_mode = PLXD_NOTIFY_ADAPTIVE;
            mode_name = "adaptive";
        } else if (strcmp(mode, "immediate") == 0) {
            s_plxd_notify_mode = PLXD_NOTIFY_IMMEDIATE;
            mode_name = "immediate";
        } else if (strcmp(mode, "spin") == 0) {
            s_plxd_notify_mode = PLXD_NOTIFY_SPIN;
            mode_name = "spin";
        } else if (strcmp(mode, "timed") == 0) {
            s_plxd_notify_mode = PLXD_NOTIFY_TIMED;
            mode_name = "timed";
        } else {
            s_plxd_notify_mode = PLXD_NOTIFY_DIRECT;
            mode_name = "direct";
        }
    }
    if (interval != NULL) {
        errno = 0;
        value = strtol(interval, &end, 10);
        if (errno == 0 && end != interval && end != NULL && *end == '\0' &&
            value >= 1 && value <= 1000000) {
            s_plxd_notify_interval_ns = value * 1000L;
        }
    }
    s_plxd_notify_debug = getenv("PLXD_NOTIFY_DEBUG") != NULL;
    fprintf(stderr, "plexusd: notify mode=%s interval_us=%ld debug=%d\n",
                  mode_name, s_plxd_notify_interval_ns / 1000L,
                  s_plxd_notify_debug ? 1 : 0);
}

/*
 * 功能：统计 topic 等待位图中的等待者数量。
 * 入参 ring：目标 topic ring。
 * 返回值：当前登记等待的连接数。
 * 备注：位图由订阅者按连接 ID 置位，断连时由 daemon 清位，因此不存在计数残留。
 */
static uint32_t plxd_waiter_total(const plx_shm_ring_t *ring)
{
    uint32_t total = 0u;
    size_t index = 0u;
    uint64_t word = 0u;

    for (index = 0u; index < PLX_SHM_WAITER_WORDS; index++) {
        word = atomic_load_explicit(&ring->waiter_bitmap[index], memory_order_acquire);
        while (word != 0u) {
            word &= word - 1u;
            total++;
        }
    }
    return total;
}

/* 扫描 dirty topic 并按 topic 合并唤醒；不读取、不转发业务 payload。 */
static void plxd_notify_topics(plxd_state_t *state)
{
    plxd_topic_record_t *record = NULL;
    plx_shm_ring_t *ring = NULL;
    size_t index = 0u;
    uint32_t dirty = 0u;
    uint32_t waiters = 0u;
    uint64_t total_waiters = 0u;
    uint64_t start_ns = 0u;
    uint64_t end_ns = 0u;
    long rv = 0;

    start_ns = plxd_monotonic_ns();
    s_plxd_notify_scans++;
    for (index = 0u; index < state->topic_count; index++) {
        record = &state->topics[index];
        if (!record->active) {
            continue;
        }
        ring = (plx_shm_ring_t *)((uint8_t *)state->mapping + record->offset);
        waiters = plxd_waiter_total(ring);
        total_waiters += waiters;
        /* 干净 topic 只读不写：避免每轮扫描对每个 topic 做一次 RMW。 */
        if (atomic_load_explicit(&ring->dirty, memory_order_acquire) == 0u) {
            continue;
        }
        dirty = atomic_exchange_explicit(&ring->dirty, 0u,
                                         memory_order_acq_rel);
        if (dirty == 0u) {
            continue;
        }
        if (waiters == 0u) {
            /* 新订阅者进入等待后会重新检查数据，不会丢失本次发布。 */
            continue;
        }
        /* 统计计数仅作累加，无需旧值。 */
        (void)atomic_fetch_add_explicit(&ring->notify_count, 1u,
                                        memory_order_relaxed);
        /* 统计计数仅作累加，无需旧值。 */
        (void)atomic_fetch_add_explicit(&ring->wake_calls, 1u,
                                        memory_order_relaxed);
        s_plxd_notify_wakes++;
        rv = syscall(SYS_futex, (uint32_t *)(void *)&ring->doorbell,
                     FUTEX_WAKE, INT_MAX, NULL, NULL, 0);
        (void)rv; /* 竞态下唤醒数可能为 0，不作为错误。 */
        if (s_plxd_notify_debug) {
            fprintf(stderr,
                          "plexusd: wake topic=%s waiters=%u wake_seq=%llu\n",
                          record->topic, (unsigned int)waiters,
                          (unsigned long long)atomic_load_explicit(
                              &ring->wake_seq, memory_order_acquire));
        }
    }
    s_plxd_total_waiters = total_waiters;
    end_ns = plxd_monotonic_ns();
    if (end_ns >= start_ns) {
        s_plxd_notify_ns += end_ns - start_ns;
    }
}

/* 根据通知模式和当前等待者数量选择下一次扫描间隔。 */
static long plxd_notify_timeout_ns(void)
{
    long timeout_ns = s_plxd_notify_interval_ns;

    if (s_plxd_notify_mode == PLXD_NOTIFY_SPIN) {
        timeout_ns = 0L;
    } else if (s_plxd_notify_mode == PLXD_NOTIFY_IMMEDIATE) {
        if (s_plxd_total_waiters > 0u) {
            timeout_ns = 0L;
        }
    } else if (s_plxd_notify_mode == PLXD_NOTIFY_TIMED) {
        timeout_ns = s_plxd_notify_interval_ns;
    } else if (s_plxd_total_waiters > 0u &&
               s_plxd_total_waiters <= (uint64_t)PLXD_ADAPTIVE_LOW_WAITERS) {
        timeout_ns = PLXD_ADAPTIVE_LOW_NS;
    }
    return timeout_ns;
}

/* 读取单调时钟，失败返回 0，调用方跳过本轮。 */
static uint64_t plxd_monotonic_ns(void)
{
    struct timespec now;
    uint64_t result = 0u;
    int rv = 0;

    memset(&now, 0, sizeof(now));
    rv = clock_gettime(CLOCK_MONOTONIC, &now);
    if (rv == 0) {
        result = (uint64_t)now.tv_sec * 1000000000ull + (uint64_t)now.tv_nsec;
    }
    return result;
}

/* 周期输出 daemon 侧指标；默认 5 秒一次，避免压测日志过大。 */
static void plxd_log_stats(plxd_state_t *state)
{
    plxd_free_block_t *block = NULL;
    uint64_t now = 0u;
    uint64_t avg_scan_ns = 0u;
    size_t free_blocks = 0u;

    now = plxd_monotonic_ns();
    if (now == 0u) {
        goto out;
    }
    if (s_plxd_last_stats_ns != 0u &&
        now - s_plxd_last_stats_ns < (uint64_t)PLXD_STATS_INTERVAL_NS) {
        goto out;
    }
    s_plxd_last_stats_ns = now;
    for (block = state->free_blocks; block != NULL; block = block->next) {
        free_blocks++;
    }
    if (s_plxd_notify_scans != 0u) {
        avg_scan_ns = s_plxd_notify_ns / s_plxd_notify_scans;
    }
    fprintf(stderr,
                  "plexusd: stats topics=%zu active_topics=%zu free_blocks=%zu"
                  " waiters=%llu scans=%llu avg_scan_us=%llu wakes=%llu"
                  " reclaimed_slots=%llu\n",
                  state->topic_count, state->active_topic_count, free_blocks,
                  (unsigned long long)s_plxd_total_waiters,
                  (unsigned long long)s_plxd_notify_scans,
                  (unsigned long long)(avg_scan_ns / 1000u),
                  (unsigned long long)s_plxd_notify_wakes,
                  (unsigned long long)s_plxd_reclaimed_slots);

out:
    return;
}

/* 处理持久控制连接，直到收到退出信号。 */
static int plxd_serve(plxd_state_t *state)
{
    struct pollfd pfds[1u + PLXD_MAX_CLIENTS];
    struct timespec notify_timeout;
    size_t client_map[1u + PLXD_MAX_CLIENTS];
    plxd_client_t *client = NULL;
    bool keep = true;
    size_t nfds = 0u;
    size_t index = 0u;
    size_t slot = 0u;
    int client_fd = -1;
    int rv = 0;
    int result = PLX_OK;

    memset(&notify_timeout, 0, sizeof(notify_timeout));
    while (!s_plxd_stop) {
        nfds = 0u;
        memset(pfds, 0, sizeof(pfds));
        pfds[nfds].fd = state->listen_fd;
        pfds[nfds].events = POLLIN;
        client_map[nfds] = PLXD_MAX_CLIENTS;
        nfds++;
        for (index = 0u; index < PLXD_MAX_CLIENTS; index++) {
            if (state->clients[index].fd < 0) {
                continue;
            }
            pfds[nfds].fd = state->clients[index].fd;
            pfds[nfds].events = POLLIN;
            client_map[nfds] = index;
            nfds++;
        }
        if (s_plxd_notify_mode == PLXD_NOTIFY_DIRECT) {
            plxd_log_stats(state);
            notify_timeout.tv_sec = PLXD_DIRECT_IDLE_SEC;
            notify_timeout.tv_nsec = 0;
        } else {
            plxd_notify_topics(state);
            plxd_log_stats(state);
            notify_timeout.tv_sec = 0;
            notify_timeout.tv_nsec = plxd_notify_timeout_ns();
        }
        rv = ppoll(pfds, nfds, &notify_timeout, NULL);
        if (rv < 0) {
            if (errno == EINTR) {
                continue;
            }
            result = PLX_ERR_IO;
            goto out;
        }
        if ((pfds[0].revents & (POLLERR | POLLHUP | POLLNVAL)) != 0) {
            result = PLX_ERR_IO;
            goto out;
        }
        if ((pfds[0].revents & POLLIN) != 0) {
            client_fd = accept4(state->listen_fd, NULL, NULL, SOCK_CLOEXEC);
            if (client_fd < 0) {
                if (errno != EINTR && errno != ECONNABORTED) {
                    result = PLX_ERR_IO;
                    goto out;
                }
            } else {
                /* 单个客户端接入失败时函数内已关闭 fd，daemon 继续服务其他连接。 */
                (void)plxd_client_accept(state, client_fd);
                client_fd = -1;
            }
        }
        for (slot = 1u; slot < nfds; slot++) {
            if (pfds[slot].revents == 0) {
                continue;
            }
            index = client_map[slot];
            if (index >= PLXD_MAX_CLIENTS) {
                continue;
            }
            client = &state->clients[index];
            if (client->fd < 0) {
                continue;
            }
            if ((pfds[slot].revents & (POLLERR | POLLHUP | POLLNVAL)) != 0) {
                plxd_client_clear(state, client);
                continue;
            }
            if ((pfds[slot].revents & POLLIN) != 0) {
                keep = true;
                rv = plxd_handle_client(state, client, &keep);
                if (rv != PLX_OK) {
                    result = rv;
                    goto out;
                }
                if (!keep) {
                    plxd_client_clear(state, client);
                }
            }
        }
    }

out:
    for (index = 0u; index < PLXD_MAX_CLIENTS; index++) {
        plxd_client_clear(state, &state->clients[index]);
    }
    (void)client_fd;
    return result;
}

/*
 * 功能：创建并运行唯一的全局共享内存管理 daemon。
 * 入参：无。
 * 返回值：正常运行并接收退出信号返回 0；初始化或控制循环失败返回 1。
 * 备注：只分配和初始化内存，不读取、写入或转发业务 payload。
 */
int main(void)
{
    plxd_state_t state;
    plxd_free_block_t *block = NULL;
    struct sockaddr_un address;
    long page_size = 0;
    size_t index = 0u;
    int rv = 0;
    int result = 1;
    void (*sig_prev)(int) = NULL;

    memset(&state, 0, sizeof(state));
    memset(&address, 0, sizeof(address));
    state.lock_fd = -1;
    state.arena_fd = -1;
    state.listen_fd = -1;
    for (index = 0u; index < PLXD_MAX_CLIENTS; index++) {
        state.clients[index].fd = -1;
    }
    (void)setvbuf(stdout, NULL, _IOLBF, 0); /* 行缓冲供脚本观察就绪状态。 */
    sig_prev = signal(SIGINT, plxd_handle_signal);
    if (sig_prev == SIG_ERR) {
        fprintf(stderr, "plexusd: failed to install SIGINT handler\n");
        goto out;
    }
    sig_prev = signal(SIGTERM, plxd_handle_signal);
    if (sig_prev == SIG_ERR) {
        fprintf(stderr, "plexusd: failed to install SIGTERM handler\n");
        goto out;
    }
    sig_prev = signal(SIGPIPE, SIG_IGN);
    if (sig_prev == SIG_ERR) {
        fprintf(stderr, "plexusd: failed to ignore SIGPIPE\n");
        goto out;
    }
    page_size = sysconf(_SC_PAGESIZE);
    if (page_size <= 0) {
        fprintf(stderr, "plexusd: invalid page size\n");
        goto out;
    }
    state.page_size = (size_t)page_size;
    rv = plxd_format_paths(&state);
    if (rv != PLX_OK) {
        fprintf(stderr, "plexusd: resource path is too long\n");
        goto out;
    }
    state.lock_fd = open(state.lock_path, O_RDWR | O_CREAT | O_CLOEXEC, 0600);
    if (state.lock_fd < 0) {
        fprintf(stderr, "plexusd: failed to open singleton lock\n");
        goto out;
    }
    rv = flock(state.lock_fd, LOCK_EX | LOCK_NB);
    if (rv < 0) {
        fprintf(stderr, "plexusd: another daemon is already running\n");
        goto out;
    }
    rv = unlink(state.socket_path);
    if (rv < 0 && errno != ENOENT) {
        fprintf(stderr, "plexusd: failed to remove stale socket\n");
        goto out;
    }
    rv = shm_unlink(state.arena_name);
    if (rv < 0 && errno != ENOENT) {
        fprintf(stderr, "plexusd: failed to remove stale arena\n");
        goto out;
    }
    state.arena_fd = shm_open(state.arena_name,
        O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    if (state.arena_fd < 0) {
        fprintf(stderr, "plexusd: failed to create arena\n");
        goto out;
    }
    rv = ftruncate(state.arena_fd, (off_t)state.page_size);
    if (rv < 0) {
        fprintf(stderr, "plexusd: failed to reserve arena header page\n");
        goto out;
    }
    state.mapping = mmap(NULL, state.page_size, PROT_READ | PROT_WRITE,
                         MAP_SHARED, state.arena_fd, 0);
    if (state.mapping == MAP_FAILED) {
        state.mapping = NULL;
        fprintf(stderr, "plexusd: failed to map arena header\n");
        goto out;
    }
    state.mapped_size = state.page_size;
    memset(state.mapping, 0, sizeof(*state.mapping));
    state.mapping->magic = PLX_SHM_PROTOCOL_MAGIC;
    state.mapping->version = PLX_SHM_PROTOCOL_VERSION;
    state.mapping->header_size = sizeof(*state.mapping);
    state.mapping->page_size = (uint32_t)state.page_size;
    state.mapping->mapped_size = state.mapped_size;
    state.mapping->max_size = PLXD_MAX_ARENA_BYTES;
    state.arena_used = state.page_size;
    state.listen_fd = socket(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0);
    if (state.listen_fd < 0) {
        fprintf(stderr, "plexusd: failed to create control socket\n");
        goto out;
    }
    address.sun_family = AF_UNIX;
    memcpy(address.sun_path, state.socket_path,
                 strlen(state.socket_path) + 1u); /* 返回值仅为目标地址。 */
    rv = bind(state.listen_fd, (struct sockaddr *)&address, sizeof(address));
    if (rv < 0) {
        fprintf(stderr, "plexusd: failed to bind control socket\n");
        goto out;
    }
    rv = chmod(state.socket_path, 0600);
    if (rv < 0) {
        fprintf(stderr, "plexusd: failed to protect control socket\n");
        goto out;
    }
    rv = listen(state.listen_fd, PLXD_LISTEN_BACKLOG);
    if (rv < 0) {
        fprintf(stderr, "plexusd: failed to listen on control socket\n");
        goto out;
    }
    printf("plexusd: arena ready, page_size=%zu\n", state.page_size);
    plxd_load_notify_config();
    rv = plxd_serve(&state);
    result = (rv == PLX_OK) ? 0 : 1;

out:
    if (state.listen_fd >= 0) {
        rv = close(state.listen_fd);
        (void)rv; /* 清理阶段不覆盖退出结果。 */
        state.listen_fd = -1;
    }
    if (state.socket_path[0] != '\0') {
        rv = unlink(state.socket_path);
        (void)rv; /* 不存在的 socket 不影响清理。 */
    }
    if (state.mapping != NULL) {
        rv = munmap(state.mapping, (size_t)state.mapped_size);
        (void)rv; /* 继续关闭 arena。 */
        state.mapping = NULL;
    }
    if (state.arena_fd >= 0) {
        rv = close(state.arena_fd);
        (void)rv; /* 继续解除全局名称。 */
        state.arena_fd = -1;
    }
    if (state.arena_name[0] != '\0') {
        rv = shm_unlink(state.arena_name);
        (void)rv; /* 下次启动也会清理遗留名称。 */
    }
    if (state.lock_fd >= 0) {
        rv = flock(state.lock_fd, LOCK_UN);
        (void)rv; /* close 同时释放锁。 */
        rv = close(state.lock_fd);
        (void)rv; /* 退出清理阶段不再中断释放流程。 */
        state.lock_fd = -1;
    }
    if (state.lock_path[0] != '\0') {
        rv = unlink(state.lock_path);
        (void)rv; /* 退出清理阶段不再中断释放流程。 */
    }
    free(state.topics);
    state.topics = NULL;
    free(state.topic_index);
    state.topic_index = NULL;
    while (state.free_blocks != NULL) {
        block = state.free_blocks;
        state.free_blocks = block->next;
        free(block);
        block = NULL;
    }
    return result;
}
