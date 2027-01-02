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
 *   2026-12-28 协议 v14：删除合并通知，保留断连兜底唤醒。
 *   2026-12-30 v15 支持传递描述符、容量限制和可选的网络工作线程。
 *   2026-12-30 v16 跟踪订阅与 SET 确认，支持跨机消息接管。
 *   2026-12-30 v17 单向提交 SET，断开前读完已提交的控制报文。
 *   2026-12-31 v18 从独立共享槽读取 SET 数据，控制报文只传递描述信息。
 *   2026-12-31 v19 通配订阅发现已有和后续创建的具体 topic。
 */
#define _GNU_SOURCE
#include "lib/internal.h"
#include "lib/shm_protocol.h"
#include "network.h"

#include <errno.h>

#define PLXD_VIEW_LIMIT (sizeof(size_t) >= 8u ? (UINT64_C(8) << 30) : PLXD_MAX_ARENA_BYTES)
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
#define PLXD_MAX_CLIENTS PLX_SHM_MAX_CONNECTIONS
#define PLXD_INDEX_TOMBSTONE UINT32_MAX

_Static_assert(PLXD_META_COUNT <= UINT16_MAX + 1u, "client topic index width");
_Static_assert(PLX_SHM_MAX_CONNECTIONS < UINT16_MAX, "reference count width");
_Static_assert(PLX_LARGE_MAX <= UINT32_MAX && PLXD_MAX_ARENA_BYTES <= UINT32_MAX, "region size width");
#define PLXD_STATS_INTERVAL_MS 5000
#define PLXD_STATS_INTERVAL_NS (UINT64_C(1000000) * PLXD_STATS_INTERVAL_MS)

static uint64_t s_plxd_generation = 0u;
static uint64_t s_plxd_last_stats_ns = 0u;
static uint64_t s_plxd_reclaimed_slots = 0u;

typedef struct plxd_free_block_s {
    uint64_t offset;
    uint64_t size;
    struct plxd_free_block_s *next;
} plxd_free_block_t;

typedef struct plxd_topic_record_s {
    const char *topic;
    uint64_t offset; /* The complete arena may span multiple GiB. */
    uint32_t requested_size;
    uint32_t region_size;
    int large_fd;
    int route;
    uint16_t refcount;
    bool active;
    bool writer_declared; /* 网络线程预映射不决定业务消息长度。 */
} plxd_topic_record_t;

typedef struct plxd_client_s {
    int fd;
    uint32_t connection_id; /* 客户端槽下标，即共享内存等待位图与槽 owner 使用的连接 ID */
    size_t topic_count;
    struct plxd_ref_s { uint16_t index; bool pinned; } *refs;
    size_t ref_capacity, position_capacity;
    uint32_t *position; /* metadata index -> reference number + 1 */
    void *pending_reply;
    bool pending_init;
    pid_t pid;
    uint64_t bytes;
} plxd_client_t;

typedef struct plxd_state_s {
    plxd_net_t *net;
    bool quiet;
    unsigned notify_threshold;
    uint64_t notify_batches;
    plxd_sets_t *sets;
    int lock_fd;
    int arena_fd;
    int meta_fd;
    plx_meta_t *meta;
    uint64_t arena_limit;
    uint64_t client_limit;
    size_t client_topics, first_free;
    int listen_fd;
    size_t page_size;
    uint64_t arena_used;
    uint64_t mapped_size, view_size;
    plxd_arena_header_t *mapping;
    plxd_topic_record_t *topics;
    uint64_t names[4][PLXD_META_COUNT / 64u];
    unsigned name_hint[4];
    size_t topic_count;
    size_t active_topic_count;
    size_t topic_capacity;
    uint32_t *topic_index;
    size_t topic_index_capacity;
    size_t topic_index_tombstones;
    plxd_free_block_t *free_blocks;
    plxd_client_t *clients;
    size_t client_capacity;
    char arena_name[64];
    char socket_path[PLXD_PATH_SIZE];
    char lock_path[PLXD_PATH_SIZE];
} plxd_state_t;

static volatile sig_atomic_t s_plxd_stop = 0;
static volatile sig_atomic_t s_plxd_detail = 0;

/* 信号处理函数只设置退出标志。 */
static void plxd_handle_signal(int signal_number)
{
    if (signal_number == SIGUSR1) {
        s_plxd_detail = 1;
    } else {
        s_plxd_stop = 1;
    }
}

/* 格式化当前用户的 daemon 资源名称。 */
static int plxd_format_paths(plxd_state_t *state)
{
    int result = PLX_OK;

    result = plx_internal_name(state->arena_name, sizeof(state->arena_name),
                              PLXD_SHM_NAME_FORMAT);
    if (result != PLX_OK) {
        goto out;
    }
    result = plx_internal_name(state->socket_path, sizeof(state->socket_path),
                              PLXD_SOCKET_PATH_FORMAT);
    if (result != PLX_OK) {
        goto out;
    }
    result = plx_internal_name(state->lock_path, sizeof(state->lock_path),
                              PLXD_LOCK_PATH_FORMAT);

out:
    return result;
}

/* 计算固定 4 槽 topic 区域的页对齐大小。 */
static int plxd_region_layout(size_t max_size, size_t page_size,
                              uint64_t *region_size)
{
    size_t remainder = 0u;
    size_t rounded = 0u;
    int result = PLX_OK;

    if ((!plx_small(max_size) && max_size < PLX_SHM_MIN_REGION_SIZE) || max_size > PLXD_MAX_ARENA_BYTES) {
        result = max_size < PLX_SHM_MIN_REGION_SIZE ? PLX_ERR_INVAL : PLX_ERR_NOMEM;
        goto out;
    }
    size_t unit = plx_subpage_bytes(max_size);
    if (unit && unit <= page_size) {
        if (unit < plx_ring_bytes(max_size)) {
            return PLX_ERR_PROTO;
        }
        *region_size = unit;
        return PLX_OK;
    }
    if (max_size < plx_ring_bytes(max_size)) {
        max_size = plx_ring_bytes(max_size);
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
    state->topic_index[bucket] = (uint32_t)record_index + 1u;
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
    uint32_t *index = NULL;
    uint32_t *old_index = NULL;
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

static bool plxd_grow_refs(plxd_client_t *c, size_t index)
{
    size_t cap = c->position_capacity;
    if (index >= cap) {
        cap = cap ? cap : 32u;
        while (cap <= index) {
            cap *= 2u;
        }
        uint32_t *pos = realloc(c->position, cap * sizeof(*pos));
        if (!pos) {
            return false;
        }
        memset(pos + c->position_capacity, 0, (cap - c->position_capacity) * sizeof(*pos));
        c->position = pos;
        c->position_capacity = cap;
    }
    if (c->topic_count == c->ref_capacity) {
        cap = c->ref_capacity ? c->ref_capacity * 2u : 32u;
        struct plxd_ref_s *refs = realloc(c->refs, cap * sizeof(*refs));
        if (!refs) {
            return false;
        }
        c->refs = refs;
        c->ref_capacity = cap;
    }
    return true;
}

static void plxd_detach(plxd_client_t *c, size_t pos)
{
    c->position[c->refs[pos].index] = 0u;
    if (pos != --c->topic_count) {
        c->refs[pos] = c->refs[c->topic_count];
        c->position[c->refs[pos].index] = (uint32_t)pos + 1u;
    }
}

/* The control thread initializes a 64-client segment before anyone
 * can reference it. Segments remain stable until this generation ends. */
static bool plxd_enable_segment(plxd_state_t *state, plx_meta_t *meta, unsigned id)
{
    unsigned w = id / 64u;
    uint64_t bit = UINT64_C(1) << w;
    if (atomic_load(&meta->segments) & bit) {
        return true;
    }
    if (posix_fallocate(state->meta_fd, PLXD_SEG_OFFSET(meta->index, w), sizeof(plx_segment_t))) {
        return false;
    }
    plx_segment_t *part = plx_segment(meta, w);
    atomic_init(&part->waiters, 0u);
    atomic_init(&part->subscribers, 0u);
    atomic_init(&part->pending, 0u);
    atomic_fetch_or(&meta->segments, bit);
    return true;
}

/* 把 topic 记录加入客户端会话，并为每个会话只增加一次引用。 */
static int plxd_client_attach_topic(plxd_state_t *state, plxd_client_t *client,
                                   size_t record_index, bool pin)
{
    plxd_topic_record_t *record = &state->topics[record_index];
    size_t index = 0u;
    int result = PLX_OK;

    if (record_index < client->position_capacity && client->position[record_index]) {
        index = client->position[record_index] - 1u;
        client->refs[index].pinned |= pin;
        goto out;
    }
    if (client->topic_count >= (client->pid == getpid() ? PLXD_META_COUNT : state->client_topics)) {
        result = PLX_ERR_LIMIT;
        goto out;
    }
    if (client->pid != getpid() && record->requested_size > state->client_limit - client->bytes) {
        result = PLX_ERR_LIMIT;
        goto out;
    }
    if (!plxd_grow_refs(client, record_index) ||
        !plxd_enable_segment(state, &state->meta[record_index], client->connection_id)) {
        return PLX_ERR_NOMEM;
    }
    client->bytes += record->requested_size;
    client->refs[client->topic_count++] = (struct plxd_ref_s){(uint16_t)record_index, pin};
    client->position[record_index] = (uint32_t)client->topic_count;
    record->refcount++;
    plxd_net_refs(state->net, record->route, record->refcount);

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

static const unsigned name_width[] = {8u, 16u, 32u, PLX_MAX_TOPIC + 1u};
static const unsigned name_start[] = {0u, 8u * PLXD_META_COUNT, 24u * PLXD_META_COUNT, 56u * PLXD_META_COUNT};

/* Only the control thread changes ownership. Every reference pins the name
 * through its final callback. Releasing a slot never moves another string. */
static const char *plxd_store_name(plxd_state_t *state, const char *name, size_t bytes)
{
    unsigned k = 0u;
    while (bytes > name_width[k]) {
        ++k;
    }
    unsigned w = state->name_hint[k];
    while (state->names[k][w] == UINT64_MAX) {
        w = (w + 1u) % (PLXD_META_COUNT / 64u);
    }
    unsigned bit = __builtin_ctzll(~state->names[k][w]);
    unsigned off = name_start[k] + (64u * w + bit) * name_width[k];
    if (posix_fallocate(state->meta_fd, PLXD_TABLE_BYTES + off, bytes)) {
        return NULL;
    }
    state->names[k][w] |= UINT64_C(1) << bit;
    state->name_hint[k] = w;
    return memcpy(plx_names(state->meta) + off, name, bytes);
}

static void plxd_release_name(plxd_state_t *state, const char *name)
{
    unsigned off = (unsigned)(name - plx_names(state->meta)), k = 3u;
    while (off < name_start[k]) {
        --k;
    }
    unsigned id = (off - name_start[k]) / name_width[k];
    state->names[k][id / 64u] &= ~(UINT64_C(1) << (id % 64u));
    state->name_hint[k] = id / 64u;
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
    atomic_store(&((plx_shm_ring_t *)((uint8_t *)state->mapping + record->offset))->state, 0u);
    atomic_store(&state->meta[record_index].generation, 0u);
    if (record->large_fd >= 0) {
        (void)close(record->large_fd);
        record->large_fd = -1;
    }
    record->active = false;
    if (record_index < state->first_free) {
        state->first_free = record_index;
    }
    record->refcount = 0u;
    plxd_release_name(state, record->topic);
    record->topic = NULL;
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

/* Connection IDs cannot be reused until this single-threaded cleanup ends. */
static void plxd_reclaim_slots(plx_shm_ring_t *ring, uint32_t connection_id)
{

    uint32_t index;
    uint64_t seq, version;

    for (index = 0u; index < PLX_SHM_SLOT_COUNT; ++index) {
        if (atomic_load_explicit(&ring->owner[index], memory_order_acquire)
                != connection_id + 1u) {
            continue;
        }
        seq = atomic_load_explicit(&plx_slot(ring, index)->seq, memory_order_acquire);
        if ((seq & 1u) == 0u) {
            version = seq >> 1u;
            plx_shm_advance(ring, index, version);
        }
        atomic_store_explicit(&ring->owner[index], 0u, memory_order_release);
        s_plxd_reclaimed_slots++;
    }
}

/* 关闭并清空一个客户端会话。 */
static void plxd_client_clear(plxd_state_t *state, plxd_client_t *client)
{
    plxd_topic_record_t *record = NULL;
    plx_shm_ring_t *ring = NULL;
    uint32_t connection_id = client->connection_id;
    uint64_t mask = UINT64_C(1) << (connection_id % 64u);
    size_t word_index = connection_id / 64u;
    size_t index = 0u;
    size_t record_index = 0u;
    plx_meta_t *meta = NULL;
    size_t slot = 0u;
    long wake_rv = 0;
    int rv = 0;

    if (client->fd < 0) {
        goto out;
    }

    free(client->pending_reply);
    client->pending_reply = NULL;
    plxd_sets_leave(state->sets, connection_id);
    /* 成功响应前已记录 topic 引用；只需处理会话持有的区域。 */
    for (index = 0u; index < client->topic_count; index++) {
        record_index = client->refs[index].index;
        if (record_index >= state->topic_count) {
            continue;
        }
        record = &state->topics[record_index];
        if (!record->active) {
            continue;
        }
        ring = (plx_shm_ring_t *)((uint8_t *)state->mapping + record->offset);
        plxd_reclaim_slots(ring, connection_id);
        /* A process may disappear between arming and posting NOTIFY. */
        (void)atomic_exchange(&state->meta[record_index].notify_queued, 0u);
        plx_mark_dirty(state->meta, (unsigned)record_index);
        meta = &state->meta[record_index];
        /* Recover a writer killed between reservation and send. The daemon
         * owns accepted messages, including those from departed writers. */
        if (atomic_load(&meta->set_state) == (int32_t)connection_id + 1) {
            plx_set_complete(meta, PLX_ERR_DELIVERY);
        }
        (void)atomic_fetch_and(&plx_segment(meta, word_index)->subscribers, ~mask);
        if (record->large_fd >= 0) {
            for (slot = 0u; slot < PLX_SHM_SLOT_COUNT; slot++) {
                (void)atomic_fetch_and(&plx_pins(meta)->readers[slot][word_index], ~mask);
            }
        }
        if ((atomic_load_explicit(&plx_segment(meta, word_index)->waiters,
                                  memory_order_acquire) & mask) != 0u) {
            (void)atomic_fetch_and_explicit(&plx_segment(meta, word_index)->waiters, ~mask,
                                            memory_order_acq_rel);
        }

        /* 即使未回收槽位，写者仍可能在切换 active_idx 后、递增门铃前退出。 */
        /* 先递增门铃再检查剩余等待者，与读者入睡路径保持 seq_cst 配对。 */
        (void)atomic_fetch_add_explicit(&meta->doorbell, 1u, memory_order_seq_cst);
        if (plx_shm_has_waiters(meta)) {
            wake_rv = syscall(SYS_futex, (uint32_t *)(void *)&meta->doorbell,
                              FUTEX_WAKE, INT_MAX, NULL, NULL, 0);
            (void)wake_rv; /* 没有等待者时唤醒数为 0，不作为错误。 */
        }

        if (record->refcount > 0u) {
            record->refcount--;
            plxd_net_refs(state->net, record->route, record->refcount);
            if (record->refcount == 0u) {
                plxd_topic_destroy(state, record_index);
            }
        }
    }
    do {
        rv = close(client->fd);
    } while (rv < 0 && errno == EINTR);
    (void)rv; /* 关闭失败也必须清空槽位。 */
    client->fd = -1;
    free(client->refs);
    free(client->position);
    client->refs = NULL;
    client->position = NULL;
    client->position_capacity = client->ref_capacity = client->topic_count = 0u;

out:
    return;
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
    if (new_size > PLXD_VIEW_LIMIT || new_size > (uint64_t)INT64_MAX) {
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
    /* Grow the view in 16 MiB segments, keeping the file length and
     * per-client mappings exact. Never access beyond the committed tail. */
    if (new_size > state->view_size) {
        const uint64_t unit = UINT64_C(16) << 20;
        uint64_t extent = (new_size + unit - 1u) / unit * unit;
        mapping = mmap(NULL, (size_t)extent, PROT_READ | PROT_WRITE, MAP_SHARED,
                       state->arena_fd, 0);
        if (mapping == MAP_FAILED) {
            result = PLX_ERR_IO;
            goto out;
        }
        old_mapping = state->mapping;
        old_size = state->view_size;
        state->mapping = mapping;
        state->view_size = extent;
    }
    state->mapped_size = new_size;
    state->mapping->mapped_size = new_size;
    if (old_mapping != NULL) {
        rv = munmap(old_mapping, (size_t)old_size);
        (void)rv; /* 新映射已生效，不覆盖成功结果。 */
    }

out:
    return result;
}

/* 小区域按自身大小对齐并共享页，普通区域仍按页对齐。回收时统一合并。 */
static int plxd_alloc_region(plxd_state_t *state, uint64_t *region_size, uint64_t *offset)
{
    uint64_t size = *region_size;
    uint64_t page = state->page_size;
    uint64_t align = size < page ? size : page;
    plxd_free_block_t **best = NULL;
    uint64_t prefix = 0u;

    for (plxd_free_block_t **link = &state->free_blocks; *link; link = &(*link)->next) {
        plxd_free_block_t *block = *link;
        /* Alignment restarts at each page. The last tiny allocation owns
         * the tail, so freeing the entire page never leaves a stranded gap. */
        uint64_t within = block->offset % page;
        uint64_t pad = (align - within % align) % align;
        if (within + pad + align > page) {
            pad = page - within;
        }
        uint64_t span = size < page ? plx_subpage_span(size, (within + pad) % page, page) : size;
        if (block->size >= pad + span && (!best || block->size < (*best)->size)) {
            best = link;
            prefix = pad;
            *region_size = span;
            if (block->size == span) {
                break;
            }
        }
    }
    if (best) {
        plxd_free_block_t *block = *best;
        *offset = block->offset + prefix;
        size = *region_size;
        uint64_t suffix = block->size - prefix - size;
        if (prefix) {
            if (suffix) {
                plxd_free_block_t *tail = malloc(sizeof(*tail));
                if (!tail) {
                    return PLX_ERR_NOMEM;
                }
                *tail = (plxd_free_block_t){*offset + size, suffix, block->next};
                block->next = tail;
            }
            block->size = prefix;
        } else if (suffix) {
            block->offset += size;
            block->size = suffix;
        } else {
            *best = block->next;
            free(block);
        }
        return PLX_OK;
    }

    /* 文件尾始终是完整的页，当前分配未用到的部分立即回到空闲链表。 */
    uint64_t grow = size < page ? page : size;
    if (size < page) {
        size = *region_size = plx_subpage_span(size, 0u, page);
    }
    if (grow > state->arena_limit - state->arena_used) {
        return PLX_ERR_NOMEM;
    }
    int rc = plxd_extend_arena(state, state->arena_used + grow);
    if (rc == PLX_OK && grow > size) {
        rc = plxd_free_region(state, state->arena_used + size, grow - size);
    }
    if (rc == PLX_OK) {
        *offset = state->arena_used;
        state->arena_used += grow;
    }
    return rc;
}

/* 在新分配区域初始化 ring 元数据，不接触既有 topic。 */
static void plxd_initialize_ring(plxd_state_t *state,
                                 const plxd_topic_record_t *record)
{
    plx_shm_ring_t *ring = NULL;
    size_t index = 0u;
    size_t word = 0u;
    plx_meta_t *meta = &state->meta[record - state->topics];
    int route = record->route;

    memset(meta, 0, sizeof(*meta));
    meta->index = (uint32_t)(record - state->topics);
    meta->name_offset = (uint32_t)(record->topic - plx_names(state->meta));

    ring = (plx_shm_ring_t *)((uint8_t *)state->mapping + record->offset);
    memset(ring, 0, sizeof(*ring));
    ring->magic = PLX_SHM_PROTOCOL_MAGIC;
    ring->version = PLX_SHM_PROTOCOL_VERSION;
    ring->header_size = record->requested_size <= 8u ? sizeof(*ring) : PLX_REGULAR_HEADER;
    ring->capacity = PLX_SHM_SLOT_COUNT;
    ring->mirror = route < 0;
    ring->payload_capacity = plx_payload_limit(record->requested_size);
    atomic_init(&meta->fixed_length, 0u);
    ring->mapping_size = record->region_size;
    ring->topic_hash = plx_internal_topic_hash(record->topic);
    atomic_init(&ring->state, 0u);
    atomic_init(&ring->ctrl, 0u);
    atomic_init(&ring->pub_seq, 0u);
    atomic_init(&plx_shm_set_slot(ring)->len, 0u);
    atomic_init(&meta->doorbell, 0u);
    atomic_init(&meta->set_state, 0);
    atomic_init(&meta->set_members, 0u);
    if (route) {
        plx_receipt_t *receipt = plx_receipt(meta);
        atomic_init(&receipt->ack, 0u);
        atomic_init(&receipt->revision, 0u);
        atomic_init(&receipt->boot, 0u);
        atomic_init(&receipt->floor, 0u);
    }
    meta->notify_threshold = (uint16_t)state->notify_threshold;
    atomic_init(&meta->notify_clients, 0u);
    atomic_init(&meta->notify_queued, 0u);
    atomic_init(&ring->publish_count, 0u);
    atomic_init(&ring->busy, 0u);
    atomic_init(&meta->wake_calls, 0u);
    atomic_init(&meta->segments, 0u);
    if (record->large_fd >= 0) {
        for (index = 0u; index < PLX_SHM_WAITER_WORDS; index++) {
            for (word = 0u; word < PLX_SHM_SLOT_COUNT; word++) {
                atomic_init(&plx_pins(meta)->readers[word][index], 0u);
            }
        }
    }
    s_plxd_generation++;
    if (s_plxd_generation == 0u) {
        s_plxd_generation++;
    }
    atomic_init(&meta->generation, s_plxd_generation);
    atomic_init(&ring->generation, s_plxd_generation);
    for (index = 0u; index < PLX_SHM_SLOT_COUNT; index++) {
        atomic_init(&ring->owner[index], 0u);
        atomic_init(&plx_slot(ring, index)->seq, 0u);
        if (ring->payload_capacity <= 8u) {
            atomic_init(&ring->tiny.lengths[index], 0u);
        } else {
            atomic_init(&ring->lengths[index], 0u);
        }
        atomic_init(&plx_slot(ring, index)->stamp_ns, 0u);
        if (ring->mirror) {
            plx_origin_t *src = &plx_extension(meta)->origin[index];
            atomic_init(&src->age_ns, 0u);
            atomic_init(&src->version, 0u);
            atomic_init(&src->boot, 0u);
        }
        atomic_init(&plx_slot(ring, index)->inline_data, 0u);
        if (ring->payload_capacity <= 8u) {
            continue;
        }
        for (word = 0u; word < ring->payload_capacity / sizeof(uint64_t); word++) {
            atomic_init(&plx_slot(ring, index)->words[PLX_PAYLOAD_WORD + word], 0u);
        }
    }
    atomic_store_explicit(&ring->state, PLX_SHM_RING_READY, memory_order_release);
    if (route) {
        plxd_sets_bind(state->sets, route, (uint32_t)(record - state->topics));
    }
}

/* The publisher cannot write a newly allocated topic until its reply.
 * Existing topics start at the committed version, never a reserved write. */
static plxd_match_t plxd_match(const plxd_state_t *state, size_t index)
{
    const plxd_topic_record_t *record = &state->topics[index];
    const plx_shm_ring_t *ring = (const plx_shm_ring_t *)((uint8_t *)state->mapping + record->offset);
    plxd_match_t match = {(uint32_t)index, (uint32_t)record->requested_size,
                          PLX_TB_VERSION(atomic_load(&ring->ctrl)), ring->mirror};

    return match;
}

static int plxd_attach_match(void *data, unsigned client, unsigned index)
{
    plxd_state_t *state = data;
    return plxd_client_attach_topic(state, &state->clients[client], index, false);
}

/* Pin all matches before a single registration becomes visible. Undo
 * newly acquired references if the complete set exceeds the client quota. */
static int plxd_watch(plxd_state_t *state, plxd_client_t *client, const char *pattern,
                      plxd_init_response_t *response)
{
    plxd_match_t *matches = calloc(state->active_topic_count + 1u, sizeof(*matches));
    size_t i, before = client->topic_count;
    unsigned count = 0u;
    int result;

    if (!matches) {
        return PLX_ERR_NOMEM;
    }
    for (i = 0u; i < state->topic_count; i++) {
        if (state->topics[i].active && plxd_matches(pattern, state->topics[i].topic)) {
            result = plxd_client_attach_topic(state, client, i, false);
            if (result != PLX_OK) {
                goto rollback;
            }
            matches[count++] = plxd_match(state, i);
        }
    }
    result = plxd_sets_watch(state->sets, client->connection_id, pattern, matches,
                             count, &response->watch_slot);
    if (result == PLX_OK) {
        free(matches);
        return result;
    }
rollback:
    free(matches);
    while (client->topic_count > before) {
        i = client->refs[client->topic_count - 1u].index;
        plxd_detach(client, client->topic_count - 1u);
        client->bytes -= state->topics[i].requested_size;
        state->topics[i].refcount--;
        plxd_net_refs(state->net, state->topics[i].route, state->topics[i].refcount);
    }
    return result;
}

/* 校验请求并执行幂等 topic 分配。 */
static int plxd_allocate_topic(plxd_state_t *state, plxd_client_t *client,
                               const plxd_init_request_t *request,
                               plxd_init_response_t *response)
{
    plxd_topic_record_t *record = NULL;
    const void *nul = NULL;
    uint64_t region_size = 0u;
    uint64_t offset = 0u;
    uint64_t size = request->max_size;
    bool automatic = request->operation == PLXD_OP_ENSURE_TOPIC;
    uint64_t hash = 0u;
    size_t topic_len = 0u;
    size_t entry = 0u;
    size_t record_index = 0u;
    size_t index = 0u;
    int result = PLX_OK;

    if (request->magic != PLX_SHM_PROTOCOL_MAGIC ||
        request->version != PLX_SHM_PROTOCOL_VERSION ||
        request->request_size != sizeof(*request) ||
        (request->operation != PLXD_OP_INIT_TOPIC && request->operation != PLXD_OP_MAP &&
         request->operation != PLXD_OP_WATCH && !automatic)) {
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
    if (request->operation == PLXD_OP_WATCH) {
        if (size) {
            return PLX_ERR_INVAL;
        }
        return plxd_watch(state, client, request->topic, response);
    }
    if (strchr(request->topic, '*') || (!automatic && !size)) {
        return PLX_ERR_INVAL;
    }
    if ((automatic && size > PLX_MAX_PAYLOAD) || size > PLX_LARGE_MAX ||
        size > SIZE_MAX / PLX_SHM_SLOT_COUNT) {
        return PLX_ERR_LIMIT;
    }

    int route = 0;
    unsigned owner = 0u;
    hash = plx_internal_topic_hash(request->topic);
    entry = plxd_topic_index_lookup(state, request->topic, hash);
    if (entry != 0u) {
        record_index = entry - 1u;
        record = &state->topics[record_index];
        if (request->operation == PLXD_OP_MAP &&
            (!(atomic_load(&state->meta[record_index].segments) &
               (UINT64_C(1) << (client->connection_id / 64u))) ||
             !(atomic_load(&plx_segment(&state->meta[record_index], client->connection_id / 64u)->subscribers) &
               (UINT64_C(1) << (client->connection_id % 64u))))) {
            return PLX_ERR_NOTFOUND;
        }
        /* 在控制线程内完成查找与创建，多个发布者只会获得一个规格。 */
        if (automatic) {
            uint32_t fixed = atomic_load(&state->meta[record_index].fixed_length);
            if (record->route < 0 || size > plx_payload_limit(record->requested_size) ||
                !plx_length_matches(fixed, (size_t)size)) {
                return PLX_ERR_INVAL;
            }
            size = record->requested_size;
        }
        if (record->requested_size != size) {
            result = PLX_ERR_INVAL;
            goto out;
        }
    } else {
        if (request->operation == PLXD_OP_MAP) {
            return PLX_ERR_NOTFOUND;
        }
        if (automatic) {
            size = plx_write_size(size);
        }
        /* 尚无记录，不可能重复引用；先检查会话是否还有空间。 */
        if (client->topic_count >= (client->pid == getpid() ? PLXD_META_COUNT : state->client_topics)) {
            result = PLX_ERR_LIMIT;
            goto out;
        }
        record_index = state->topic_count;
        for (index = state->first_free; index < state->topic_count; index++) {
            if (!state->topics[index].active) {
                record_index = index;
                break;
            }
        }
        if (record_index >= PLXD_META_COUNT) {
            return PLX_ERR_LIMIT;
        }
        result = plxd_net_plan(state->net, request->topic, &route, &owner,
                               (unsigned)record_index, &size, automatic);
        if (result != PLX_OK) {
            goto out;
        }
        if (automatic && route < 0) {
            return PLX_ERR_INVAL;
        }
        /* 传统跨机路由可能把自动规格提升至 64 KiB，按最终规格校验配额。 */
        if (client->pid != getpid() && size > state->client_limit - client->bytes) {
            return PLX_ERR_LIMIT;
        }
        result = plxd_region_layout(size >= PLX_LARGE_THRESHOLD ?
                                    PLX_SHM_MIN_REGION_SIZE : (size_t)size,
                                    state->page_size, &region_size);
        if (result != PLX_OK) {
            goto out;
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
        result = plxd_alloc_region(state, &region_size, &offset);
        if (result != PLX_OK) {
            goto out;
        }
        /* Reserve only pages we touch, even when /dev/shm is nearly full. */
        if (posix_fallocate(state->arena_fd, (off_t)offset, (off_t)plx_ring_bytes(size)) != 0 ||
            (route && posix_fallocate(state->meta_fd, PLXD_RECEIPT_OFFSET(record_index), sizeof(plx_receipt_t))) ||
            (route < 0 && posix_fallocate(state->meta_fd, PLXD_EXT_OFFSET(record_index), sizeof(plx_extension_t))) ||
            (size >= PLX_LARGE_THRESHOLD && posix_fallocate(state->meta_fd, PLXD_PIN_OFFSET(record_index), sizeof(plx_pins_t))) ||
            posix_fallocate(state->meta_fd, (off_t)(record_index * sizeof(plx_meta_t)), sizeof(plx_meta_t)) != 0) {
            (void)plxd_free_region(state, offset, region_size);
            result = PLX_ERR_NOMEM;
            goto out;
        }
        record = &state->topics[record_index];
        memset(record, 0, sizeof(*record));
        record->large_fd = -1;
        if (size >= PLX_LARGE_THRESHOLD) {
            record->large_fd = memfd_create("plx-large", MFD_CLOEXEC);
            if (record->large_fd < 0 ||
                ftruncate(record->large_fd, (off_t)(size * PLX_SHM_SLOT_COUNT)) < 0) {
                if (record->large_fd >= 0) {
                    (void)close(record->large_fd);
                    record->large_fd = -1;
                }
                (void)plxd_free_region(state, offset, region_size);
                result = PLX_ERR_NOMEM;
                goto out;
            }
        }
        record->topic = plxd_store_name(state, request->topic, topic_len + 1u);
        if (!record->topic) {
            if (record->large_fd >= 0) {
                (void)close(record->large_fd);
                record->large_fd = -1;
            }
            (void)plxd_free_region(state, offset, region_size);
            result = PLX_ERR_NOMEM;
            goto out;
        }
        record->route = route;
        record->requested_size = (uint32_t)size;
        record->offset = offset;
        record->region_size = (uint32_t)region_size;
        plxd_initialize_ring(state, record);
        record->active = true;
        plxd_topic_index_insert(state, record_index, hash);
        if (record_index == state->topic_count) {
            state->topic_count++;
        }
        state->first_free = record_index + 1u;
        state->active_topic_count++;
        state->mapping->topic_count = (uint64_t)state->active_topic_count;
    }

    result = plxd_client_attach_topic(state, client, record_index,
                                      request->operation == PLXD_OP_INIT_TOPIC || automatic);
    if (result != PLX_OK) {
        if (entry == 0u) {
            plxd_topic_destroy(state, record_index);
        }
        goto out;
    }
    /* 首个业务写者声明模式，订阅、网络预映射和失败的配额申请都不能抢占。 */
    if (!record->writer_declared && client->pid != getpid() &&
        (automatic || request->operation == PLXD_OP_INIT_TOPIC)) {
        record->writer_declared = true;
        if (automatic) {
            atomic_store(&state->meta[record_index].fixed_length, (uint32_t)request->max_size + 1u);
        }
    }
    if (!entry) {
        plxd_match_t match = plxd_match(state, record_index);
        plxd_sets_expand(state->sets, &match, plxd_attach_match, state);
        if (owner) {
            /* Keep a directory reference through the initial mapping gap
             * and until the worker explicitly retires the idle route. */
            record->refcount++;
            plxd_net_register(state->net, record->topic, route, owner, record->requested_size,
                              automatic ? &state->meta[record_index] : NULL);
            plxd_net_refs(state->net, route, record->refcount);
        }
    }
    if (automatic) {
        response->topic_size = record->requested_size;
    }
    response->meta_index = record_index;
    response->offset = record->offset;
    response->region_size = record->region_size;
    response->capacity = PLX_SHM_SLOT_COUNT;

out:
    return result;
}

/* Only the control thread changes local subscriber bits. Keep an explicit
 * topic_init reference even if the last matching watch has been removed. */
static void plxd_prune(plxd_state_t *state, plxd_client_t *client)
{
    unsigned id = client->connection_id;
    size_t i = 0u;

    while (i < client->topic_count) {
        size_t index = client->refs[i].index;
        plxd_topic_record_t *record = &state->topics[index];
        if (client->refs[i].pinned ||
            (atomic_load(&plx_segment(&state->meta[index], id / 64u)->subscribers) & (UINT64_C(1) << (id % 64u)))) {
            i++;
            continue;
        }
        client->bytes -= record->requested_size;
        plxd_detach(client, i);
        record->refcount--;
        plxd_net_refs(state->net, record->route, record->refcount);
        if (record->refcount == 0u) {
            plxd_topic_destroy(state, index);
        }
    }
}

/* 使用同一条控制消息传递数据区、通知表和可选的大对象描述符。 */
static ssize_t plxd_reply(plxd_state_t *state, int fd, plxd_init_response_t *response)
{
    union { struct cmsghdr align; char bytes[CMSG_SPACE(3u * sizeof(int))]; } control;
    struct iovec iov = {response, sizeof(*response)};
    struct msghdr msg = {0};
    struct cmsghdr *cmsg = NULL;
    int fds[3] = {state->arena_fd, state->meta_fd, -1};
    size_t bytes = 0u;

    msg.msg_iov = &iov;
    msg.msg_iovlen = 1u;
    if (response->status == PLX_OK) {
        if (response->region_size) {
            fds[2] = state->topics[response->meta_index].large_fd;
        }
        bytes = (fds[2] < 0 ? 2u : 3u) * sizeof(int);
        memset(&control, 0, sizeof(control));
        msg.msg_control = control.bytes;
        msg.msg_controllen = CMSG_SPACE(bytes);
        cmsg = CMSG_FIRSTHDR(&msg);
        cmsg->cmsg_level = SOL_SOCKET;
        cmsg->cmsg_type = SCM_RIGHTS;
        cmsg->cmsg_len = CMSG_LEN(bytes);
        memcpy(CMSG_DATA(cmsg), fds, bytes);
    }
    return sendmsg(fd, &msg, MSG_NOSIGNAL | MSG_DONTWAIT);
}

/* SOCK_SEQPACKET preserves message boundaries. Keep at most one reply
 * per connection, stop reading it while blocked, and never repeat an op. */
static bool plxd_respond(plxd_state_t *state, plxd_client_t *client, void *data, bool init)
{
    plxd_set_reply_t *reply = data;
    size_t size = init ? sizeof(plxd_init_response_t) : PLXD_SET_REPLY_SIZE + reply->len;
    ssize_t sent;

    do {
        sent = init ? plxd_reply(state, client->fd, data) :
                      send(client->fd, data, size, MSG_NOSIGNAL | MSG_DONTWAIT);
    } while (sent < 0 && errno == EINTR && !s_plxd_stop);
    if (sent < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
        if (!client->pending_reply) {
            client->pending_reply = malloc(size);
            if (!client->pending_reply) {
                return false;
            }
            memcpy(client->pending_reply, data, size);
            client->pending_init = init;
        }
        return true;
    }
    free(client->pending_reply);
    client->pending_reply = NULL;
    return sent == (ssize_t)size;
}

/* 处理单个请求；业务错误只写入响应，返回值表示是否保留此连接。 */
static bool plxd_handle_client(plxd_state_t *state, plxd_client_t *client)
{
    union { plxd_init_request_t init; plxd_set_request_t set; } request;
    plxd_set_request_t *r = &request.set;
    plxd_init_response_t response;
    plxd_set_reply_t reply = {0};
    int route;
    size_t i;
    ssize_t io_size = 0;
    bool keep = true;

    if (client->pending_reply) {
        return plxd_respond(state, client, client->pending_reply, client->pending_init);
    }
    memset(&request, 0, sizeof(request));
    memset(&response, 0, sizeof(response));
    response.magic = PLX_SHM_PROTOCOL_MAGIC;
    response.version = PLX_SHM_PROTOCOL_VERSION;
    response.response_size = sizeof(response);
    response.connection_id = client->connection_id;
    do {
        io_size = recv(client->fd, &request, sizeof(request), MSG_TRUNC | MSG_DONTWAIT);
    } while (io_size < 0 && errno == EINTR && !s_plxd_stop);
    if (io_size < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            goto out;
        }
        keep = false;
        goto out;
    }
    if (!io_size) {
        keep = false;
        goto out;
    }
    if (r->magic == PLXD_SET_MAGIC) {
        keep = false;
        if (io_size != (ssize_t)PLXD_SET_REQUEST_SIZE || r->version != PLX_SHM_PROTOCOL_VERSION ||
            r->len > PLX_MAX_PAYLOAD ||
            (r->op != PLXD_SET_BEGIN && r->len)) {
            goto out;
        }
        if (r->index == PLXD_WATCH_INDEX(client->connection_id) &&
            (r->op == PLXD_SUB_LIST || r->op == PLXD_SUB_REMOVE)) {
            keep = plxd_sets_request(state->sets, r, client->connection_id, &reply, 0, NULL);
        }
        if (!keep && r->index < client->position_capacity && client->position[r->index]) {
            i = client->position[r->index] - 1u;
            plxd_topic_record_t *record = &state->topics[r->index];
            plx_shm_ring_t *ring = (plx_shm_ring_t *)((uint8_t *)state->mapping + record->offset);
            if (r->len > ring->payload_capacity ||
                (r->op == PLXD_SET_BEGIN &&
                 !plx_length_matches(atomic_load(&state->meta[r->index].fixed_length), r->len))) {
                goto out;
            }
            route = record->route;
            if (r->op == PLXD_NOTIFY) {
                plx_meta_t *meta = &state->meta[r->index];
                if (r->id == atomic_load(&meta->generation) && atomic_exchange(&meta->notify_queued, 0u)) {
                    plx_notify_local(state->meta, r->index);
                    state->notify_batches++;
                }
                return true; /* One-way, never interfere with a synchronous reply. */
            }
            if (r->op == PLXD_ROUTE_RELEASE && client->pid == getpid()) {
                /* The worker paused use of this mapping while requesting
                 * release. No external reference may have joined since. */
                reply.status = PLX_ERR_BUSY;
                if (record->refcount == 2u &&
                    plxd_net_release(state->net, route, r->index, r->id)) {
                    client->bytes -= record->requested_size;
                    plxd_detach(client, i);
                    plxd_topic_destroy(state, r->index);
                    reply.status = PLX_OK;
                }
                keep = true;
            } else {
                keep = plxd_sets_request(state->sets, r, client->connection_id, &reply,
                                         route, plx_shm_set_slot(ring));
            }
        }
        if (keep && r->op != PLXD_SET_BEGIN) {
            if (r->op == PLXD_SUB_REMOVE && reply.status == PLX_OK) {
                plxd_prune(state, client);
            }
            keep = plxd_respond(state, client, &reply, false);
        }
        goto out;
    }
    if (io_size != (ssize_t)sizeof(request.init)) {
        response.status = PLX_ERR_INVAL;
    } else {
        response.status = plxd_allocate_topic(state, client, &request.init, &response);
    }
    keep = plxd_respond(state, client, &response, true);

out:
    return keep;
}

/* 查找空闲客户端槽。 */
static plxd_client_t *plxd_client_find_free(plxd_state_t *state)
{
    for (size_t i = 0; i < state->client_capacity; ++i) {
        if (state->clients[i].fd < 0) {
            return &state->clients[i];
        }
    }
    const size_t old = state->client_capacity;
    if (old == PLXD_MAX_CLIENTS) {
        return NULL;
    }
    size_t size = old ? old * 2u : 32u;
    plxd_client_t *table = realloc(state->clients, size * sizeof(*table));
    if (!table) {
        return NULL;
    }
    for (size_t i = old; i < size; ++i) {
        table[i] = (plxd_client_t){.fd = -1};
    }
    state->clients = table;
    state->client_capacity = size;
    return &table[old];
}

/* 接受一个新控制连接并登记 peer credentials。 */
static int plxd_client_accept(plxd_state_t *state, int fd)
{
    struct ucred cred;
    uid_t my_uid = 0;
    socklen_t cred_len = sizeof(cred);
    plxd_client_t *client = NULL;
    int rv = 0;
    int result = PLX_OK;

    memset(&cred, 0, sizeof(cred));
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
    client->fd = fd;
    client->bytes = 0u;
    client->pid = cred.pid;
    client->connection_id = (uint32_t)(client - state->clients);
    /* Back the bell and its dirty bits before their first access. Most
     * nodes only need a handful of the 4096 possible connections. */
    unsigned index = PLXD_WATCH_INDEX(client->connection_id);
    if (posix_fallocate(state->meta_fd, index * sizeof(plx_meta_t), sizeof(plx_meta_t)) ||
        posix_fallocate(state->meta_fd, PLXD_EXT_OFFSET(index), sizeof(plx_extension_t))) {
        client->fd = -1;
        result = PLX_ERR_NOMEM;
        goto close_fail;
    }
    plx_meta_t *bell = &state->meta[index];
    if (!bell->index) {
        bell->index = PLXD_WATCH_INDEX(client->connection_id);
    }
    if (!plxd_enable_segment(state, bell, client->connection_id)) {
        client->fd = -1;
        result = PLX_ERR_NOMEM;
        goto close_fail;
    }
    atomic_store(&bell->indexed, 0u);
    for (unsigned w = 0; w < PLX_DIRTY_WORDS; ++w) {
        atomic_store(plx_dirty_word(bell, w), 0u);
    }
    atomic_init(&bell->doorbell, 0u);
    atomic_init(&bell->watch_revision, 0u);
    atomic_store(&plx_segment(bell, client->connection_id / 64u)->waiters, 0u);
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

/* 周期输出 daemon 侧指标；每 5 秒一次，避免压测日志过大。 */
static void plxd_log_stats(plxd_state_t *state)
{
    plxd_free_block_t *block = NULL;
    uint64_t now = 0u;
    size_t free_blocks = 0u;
    size_t i, j;
    uint64_t busy = 0u, wakes = 0u, subs = 0u, requested = 0u;

    if (state->quiet && !s_plxd_detail) {
        return;
    }
    now = plxd_monotonic_ns();
    if (now == 0u) {
        goto out;
    }
    if (!s_plxd_detail && s_plxd_last_stats_ns != 0u &&
        now - s_plxd_last_stats_ns < (uint64_t)PLXD_STATS_INTERVAL_NS) {
        goto out;
    }
    s_plxd_last_stats_ns = now;
    for (block = state->free_blocks; block != NULL; block = block->next) {
        free_blocks++;
    }
    for (i = 0u; i < state->topic_count; i++) {
        if (!state->topics[i].active) {
            continue;
        }
        requested += state->topics[i].requested_size;
        const plx_shm_ring_t *ring = (const plx_shm_ring_t *)
            ((const uint8_t *)state->mapping + state->topics[i].offset);
        if (s_plxd_detail) {
            fprintf(stderr, "plexusd: local_topic=%s bytes=%llu ring=%llu refs=%zu pubs=%llu busy=%llu wakes=%llu\n",
                    state->topics[i].topic, (unsigned long long)state->topics[i].requested_size,
                    (unsigned long long)state->topics[i].region_size, (size_t)state->topics[i].refcount,
                    (unsigned long long)atomic_load(&ring->publish_count),
                    (unsigned long long)atomic_load(&ring->busy),
                    (unsigned long long)atomic_load(&state->meta[i].wake_calls));
        }
        busy += atomic_load(&ring->busy);
        wakes += atomic_load(&state->meta[i].wake_calls);
        for (uint64_t used = atomic_load(&state->meta[i].segments); used; used &= used - 1u) {
            j = __builtin_ctzll(used);
            subs += __builtin_popcountll(atomic_load(&plx_segment(&state->meta[i], j)->subscribers));
        }
    }
    for (i = 0u; i < state->client_capacity; i++) {
        if (state->clients[i].fd >= 0) {
            fprintf(stderr, "plexusd: client pid=%d topics=%zu requested=%llu\n",
                    state->clients[i].pid, state->clients[i].topic_count,
                    (unsigned long long)state->clients[i].bytes);
        }
    }
    if (state->notify_threshold) {
        fprintf(stderr, "plexusd: notify_threshold=%u notify_batches=%llu\n",
                state->notify_threshold, (unsigned long long)state->notify_batches);
    }
    s_plxd_detail = 0;
    fprintf(stderr, "plexusd: arena=%llu requested=%llu interests=%llu busy=%llu wakes=%llu\n",
            (unsigned long long)state->arena_used, (unsigned long long)requested,
            (unsigned long long)subs, (unsigned long long)busy, (unsigned long long)wakes);
    fprintf(stderr,
                  "plexusd: stats topics=%zu active_topics=%zu free_blocks=%zu"
                  " reclaimed_slots=%llu\n",
                  state->topic_count, state->active_topic_count, free_blocks,
                  (unsigned long long)s_plxd_reclaimed_slots);

out:
    return;
}

/* 处理持久控制连接，直到收到退出信号。 */
static int plxd_serve(plxd_state_t *state)
{
    struct pollfd pfds[2u + PLXD_MAX_CLIENTS];
    size_t client_map[2u + PLXD_MAX_CLIENTS];
    plxd_client_t *client = NULL;
    bool keep = true;
    size_t nfds = 0u;
    size_t index = 0u;
    size_t slot = 0u;
    int client_fd = -1;
    int rv = 0;
    int result = PLX_OK;

    while (!s_plxd_stop) {
        nfds = 0u;
        memset(pfds, 0, (state->client_capacity + 2u) * sizeof(*pfds));
        pfds[nfds].fd = state->listen_fd;
        pfds[nfds].events = POLLIN;
        client_map[nfds] = PLXD_MAX_CLIENTS;
        nfds++;
        pfds[nfds].fd = plxd_net_fd(state->net);
        pfds[nfds].events = POLLIN;
        nfds++;
        for (index = 0u; index < state->client_capacity; index++) {
            if (state->clients[index].fd < 0) {
                continue;
            }
            pfds[nfds].fd = state->clients[index].fd;
            pfds[nfds].events = state->clients[index].pending_reply ? POLLOUT : POLLIN;
            client_map[nfds] = index;
            nfds++;
        }
        plxd_log_stats(state);
        rv = poll(pfds, nfds, 250);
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
        if (pfds[1].revents) {
            if (!plxd_net_ready(state->net)) {
                fprintf(stderr, "plexusd: network worker failed\n");
                result = PLX_ERR_IO;
                goto out;
            }
            printf("plexusd: arena ready, page_size=%zu network=ready\n", state->page_size);
        }
        for (slot = 2u; slot < nfds; slot++) {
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
            /* A publisher may close immediately after a one-way SET. Drain
             * queued packets before clearing its connection on POLLHUP. */
            keep = (pfds[slot].revents & pfds[slot].events) && plxd_handle_client(state, client);
            if (!keep) {
                plxd_client_clear(state, client);
            }
        }
    }

out:
    /* Stop accepting loopback RPCs and interrupt the worker's existing
     * request before join. A queued but unaccepted connection is reset
     * by closing the listener. Keep all mappings alive through join. */
    if (state->net) {
        (void)close(state->listen_fd);
        state->listen_fd = -1;
        for (index = 0u; index < state->client_capacity; index++) {
            client = &state->clients[index];
            if (client->fd >= 0 && client->pid == getpid()) {
                (void)shutdown(client->fd, SHUT_RDWR);
            }
        }
    }
    plxd_net_stop(state->net);
    state->net = NULL;
    for (index = 0u; index < state->client_capacity; index++) {
        plxd_client_clear(state, &state->clients[index]);
    }
    (void)client_fd;
    return result;
}

/*
 * 功能：创建并运行唯一的全局共享内存管理 daemon。
 * 入参：可选的网络配置及进程、arena 字节配额。
 * 返回值：正常运行并接收退出信号返回 0；初始化或控制循环失败返回 1。
 * 备注：网络工作线程持有独立的本地上下文。
 */
int main(int argc, char **argv)
{
    static plxd_state_t state;
    const char *file = NULL;
    static plxd_config_t cfg;
    bool legacy = false;
    char *end = NULL;
    int arg;
    uint64_t value;
    plxd_free_block_t *block = NULL;
    struct sockaddr_un address;
    long page_size = 0;
    int rv = 0;
    int result = 1;
    bool socket_bound = false;
    void (*sig_prev)(int) = NULL;

    memset(&state, 0, sizeof(state));
    memset(&address, 0, sizeof(address));
    state.lock_fd = -1;
    state.arena_fd = -1;
    state.meta_fd = -1;
    state.listen_fd = -1;
    for (arg = 1; arg < argc; arg += 2) {
        if (!strcmp(argv[arg], "--quiet")) {
            state.quiet = true;
            arg--;
            continue;
        }
        if (arg + 1 >= argc) {
            fprintf(stderr, "usage: plexusd [--quiet] [--config file | --net file] [--client-bytes n] [--client-topics n] [--arena-bytes n]\n");
            goto out;
        }
        if (!strcmp(argv[arg], "--config") || !strcmp(argv[arg], "--net")) {
            if (file) {
                fprintf(stderr, "plexusd: specify only one --config or --net file\n");
                goto out;
            }
            legacy = !strcmp(argv[arg], "--net");
            file = argv[arg + 1];
            continue;
        }
        errno = 0;
        value = strtoull(argv[arg + 1], &end, 10);
        if (*end || errno || !value || argv[arg + 1][0] == '-') {
            goto out;
        }
        if (!strcmp(argv[arg], "--client-bytes")) {
            state.client_limit = value;
        } else if (!strcmp(argv[arg], "--client-topics") && value <= PLXD_META_COUNT) {
            state.client_topics = value;
        } else if (!strcmp(argv[arg], "--arena-bytes") && value <= PLXD_VIEW_LIMIT) {
            state.arena_limit = value;
        } else {
            goto out;
        }
    }
    /* Read once before creating any resources. CLI limits override file defaults. */
    if (file && !plxd_parse_config(&cfg, file, legacy)) {
        goto out;
    }
    if (cfg.arena_bytes > PLXD_VIEW_LIMIT) {
        fprintf(stderr, "plexusd: arena-bytes exceeds the platform limit\n");
        goto out;
    }
    state.quiet |= cfg.quiet;
    state.notify_threshold = cfg.notify_threshold;
    if (!state.arena_limit) {
        state.arena_limit = cfg.arena_bytes ? cfg.arena_bytes : PLXD_MAX_ARENA_BYTES;
    }
    if (!state.client_limit) {
        state.client_limit = cfg.client_bytes ? cfg.client_bytes : UINT64_MAX;
    }
    if (!state.client_topics) {
        state.client_topics = cfg.client_topics ? cfg.client_topics : PLXD_META_COUNT;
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
    if (signal(SIGUSR1, plxd_handle_signal) == SIG_ERR) {
        goto out;
    }
    sig_prev = signal(SIGPIPE, SIG_IGN);
    if (sig_prev == SIG_ERR) {
        fprintf(stderr, "plexusd: failed to ignore SIGPIPE\n");
        goto out;
    }
    page_size = sysconf(_SC_PAGESIZE);
    if (page_size <= 0 || (uint64_t)page_size > state.arena_limit) {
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
    rv = posix_fallocate(state.arena_fd, 0, (off_t)state.page_size);
    if (rv != 0) {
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
    state.view_size = state.mapped_size = state.page_size;
    memset(state.mapping, 0, sizeof(*state.mapping));
    state.mapping->magic = PLX_SHM_PROTOCOL_MAGIC;
    state.mapping->version = PLX_SHM_PROTOCOL_VERSION;
    state.mapping->header_size = sizeof(*state.mapping);
    state.mapping->page_size = (uint32_t)state.page_size;
    state.mapping->mapped_size = state.mapped_size;
    state.mapping->max_size = state.arena_limit;
    state.meta_fd = memfd_create("plx-meta", MFD_CLOEXEC);
    if (state.meta_fd < 0 || ftruncate(state.meta_fd, PLXD_META_BYTES) < 0) {
        fprintf(stderr, "plexusd: cannot create notification table\n");
        goto out;
    }
    state.meta = mmap(NULL, PLXD_META_BYTES, PROT_READ | PROT_WRITE, MAP_SHARED, state.meta_fd, 0);
    if (state.meta == MAP_FAILED) {
        state.meta = NULL;
        fprintf(stderr, "plexusd: cannot map notification table\n");
        goto out;
    }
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
    socket_bound = true;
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
    state.sets = plxd_sets_open(state.meta);
    if (!state.sets) {
        goto out;
    }
    if (cfg.enabled) {
        state.net = plxd_net_start(&cfg, state.sets, state.quiet);
        if (state.net == NULL) {
            goto out;
        }
    } else {
        printf("plexusd: arena ready, page_size=%zu network=off\n", state.page_size);
    }
    rv = plxd_serve(&state);
    result = (rv == PLX_OK) ? 0 : 1;

out:
    if (state.listen_fd >= 0) {
        rv = close(state.listen_fd);
        (void)rv; /* 清理阶段不覆盖退出结果。 */
        state.listen_fd = -1;
    }
    if (socket_bound) {
        rv = unlink(state.socket_path);
        (void)rv; /* 不存在的 socket 不影响清理。 */
    }
    plxd_sets_close(state.sets);
    if (state.meta != NULL) {
        (void)munmap(state.meta, PLXD_META_BYTES);
    }
    if (state.meta_fd >= 0) {
        (void)close(state.meta_fd);
    }
    if (state.mapping != NULL) {
        rv = munmap(state.mapping, (size_t)state.view_size);
        (void)rv; /* 继续关闭 arena。 */
        state.mapping = NULL;
    }
    if (state.arena_fd >= 0) {
        rv = shm_unlink(state.arena_name);
        (void)rv; /* 下次启动也会清理遗留名称。 */
        rv = close(state.arena_fd);
        (void)rv; /* 退出清理阶段不再中断释放流程。 */
        state.arena_fd = -1;
    }
    if (state.lock_fd >= 0) {
        /* 关闭描述符释放锁，保留锁文件，保证所有实例争用同一 inode。 */
        rv = close(state.lock_fd);
        (void)rv; /* 退出清理阶段不再中断释放流程。 */
        state.lock_fd = -1;
    }
    free(state.topics);
    state.topics = NULL;
    free(state.clients);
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
