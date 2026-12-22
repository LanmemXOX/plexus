/*
 * 创建日期: 2026-11-11
 * 功能: 由 plexusd 分配全局 arena 的共享内存发布订阅后端（本分支唯一实现）。
 * 历史:
 *   2026-11-12 移除 io_uring 和 AF_UNIX 数据面，改为共享 ring 与 futex。
 *   2026-11-13 改为 daemon 按页分配固定 topic 区域，控制面仅申请空间。
 *   2026-11-24 仅唤醒睡眠订阅者，消息槽直接保存 payload 并隔离热点行。
 *   2026-11-26 裁剪为只保留共享内存后端，删除 epoll 对照实现与编译期选择，
 *              文件由 backend_uring.c 更名为 backend_shm.c。
 *   2026-11-26 合并同构的资源名与 flock 辅助函数，拆分 ring 校验并简化计数。
 *   2026-11-26 poll 等待状态统一在出口清除，避免异常路径遗留唤醒标志。
 *   2026-12-03 订阅改为每订阅独立绑定，plx_poll 遍历多订阅。
 *   2026-12-03 发布热路径移除 flock，只写 slot / write_pos / wake_seq / dirty。
 *   2026-12-22 移除共享订阅槽与分片注册锁，读游标改为进程本地。
 *   2026-12-22 v11 等待者改为连接位图；发布区分预留/已提交位置，槽位使用带 owner 的
 *              独占 claim，payload 按 64 位原子字读写。
 */
#define _GNU_SOURCE
#include "internal.h"
#include "shm_protocol.h"

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <linux/futex.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/time.h>
#include <sys/types.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>

#define PLX_SHM_NAME_SIZE 64u
/* 槽位被占用时换位置重试的次数；超过后返回 PLX_ERR_BUSY，不阻塞其他写者。 */
#define PLX_SHM_PUB_ATTEMPTS 8u
/* 单个槽位上 CAS 争用的重试上限；超过即视为槽位被占用。 */
#define PLX_SHM_CLAIM_RETRIES 4u

/*
 * 测试停顿钩子：仅在定义 PLX_TEST_HOOKS 时启用，用于确定性地构造
 * “预留后暂停 / 占槽后暂停 / 提交槽位后暂停”的多写者时序。
 */
#ifdef PLX_TEST_HOOKS
void (*plx_test_hook)(int stage, uint64_t position) = NULL;
#define PLX_TEST_HOOK(stage, position)                                         \
    do {                                                                       \
        if (plx_test_hook != NULL) {                                           \
            plx_test_hook((stage), (position));                                \
        }                                                                      \
    } while (0)
#else
#define PLX_TEST_HOOK(stage, position) ((void)0)
#endif

typedef struct plx_shm_topic_s plx_shm_topic_t;

struct plx_shm_topic_s {
    char topic[PLX_MAX_TOPIC + 1u];
    uint64_t requested_size;
    uint64_t offset;
    uint64_t region_size;
    uint64_t capacity;
    uint64_t generation;
    plx_shm_ring_t *ring;
    plx_shm_topic_t *next;
};

struct plx_backend_sub_s {
    plx_shm_topic_t *topic;
    uint64_t cursor; /* 进程本地读游标：已消费到的逻辑写位置 */
};

typedef struct plx_shm_state_s {
    int arena_fd;
    int control_fd;
    uint32_t connection_id;   /* daemon 分配的控制连接 ID */
    bool connection_known;    /* 是否已从控制响应取得连接 ID */
    bool invalid;             /* 控制面失败后上下文失效，必须重新 plx_open */
    plx_shm_topic_t *topics;
} plx_shm_state_t;

/* 统计位图中的等待者数量。 */
static uint32_t plx_shm_waiter_total(const plx_shm_ring_t *ring)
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

/* 置位本连接在该 topic 上的等待位；每个去重 ring 独立置位。 */
static void plx_shm_waiter_enter(plx_shm_state_t *state, plx_shm_ring_t *ring)
{
    uint64_t mask = UINT64_C(1) << (state->connection_id % 64u);

    (void)atomic_fetch_or_explicit(
        &ring->waiter_bitmap[state->connection_id / 64u], mask,
        memory_order_acq_rel);
}

/* 撤销本连接在该 topic 上的等待位；每个去重 ring 独立清位。 */
static void plx_shm_waiter_leave(plx_shm_state_t *state, plx_shm_ring_t *ring)
{
    uint64_t mask = UINT64_C(1) << (state->connection_id % 64u);

    (void)atomic_fetch_and_explicit(
        &ring->waiter_bitmap[state->connection_id / 64u], ~mask,
        memory_order_acq_rel);
}

/* 控制面失败后上下文失效：已有映射不得再使用旧连接 ID 写位图或 claim。 */
static bool plx_shm_state_ok(const plx_shm_state_t *state)
{
    return state != NULL && !state->invalid;
}

/* 按给定格式生成当前用户的 daemon 资源名。 */
static int plx_shm_format_name(char *buf, size_t size, const char *format)
{
    int written = 0;
    int result = PLX_OK;

    written = snprintf(buf, size, format, (unsigned long)getuid());
    if (written < 0 || (size_t)written >= size) {
        result = PLX_ERR_IO;
    }
    return result;
}

/* 查询本机页大小并检查系统返回值。 */
static int plx_shm_page_size(size_t *page_size)
{
    long value = 0;
    int result = PLX_OK;

    value = sysconf(_SC_PAGESIZE);
    if (value <= 0) {
        result = PLX_ERR_IO;
        goto out;
    }
    *page_size = (size_t)value;

out:
    return result;
}

/* 校验 daemon 返回的 ring 布局、固定容量和原子能力。 */
static int plx_shm_validate(const plx_shm_ring_t *ring, uint64_t region_size,
                            uint64_t capacity, const char *topic)
{
    bool atomics_lock_free = false;
    int result = PLX_OK;

    atomics_lock_free = atomic_is_lock_free(&ring->reserve_pos) &&
                        atomic_is_lock_free(&ring->committed_pos) &&
                        atomic_is_lock_free(&ring->wake_seq) &&
                        atomic_is_lock_free(&ring->doorbell) &&
                        atomic_is_lock_free(&ring->waiter_bitmap[0]) &&
                        atomic_is_lock_free(&ring->dirty) &&
                        atomic_is_lock_free(&ring->notify_count) &&
                        atomic_is_lock_free(&ring->wake_calls) &&
                        atomic_is_lock_free(&ring->generation);
    if (!atomics_lock_free) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    /* 头部字段必须与本进程编译期的协议版本一致。 */
    if (ring->magic != PLX_SHM_PROTOCOL_MAGIC ||
        ring->version != PLX_SHM_PROTOCOL_VERSION ||
        ring->header_size != sizeof(*ring) ||
        ring->payload_capacity != PLX_SHM_PAYLOAD_CAPACITY ||
        ring->mapping_size != region_size || ring->capacity != capacity ||
        capacity < PLX_SHM_MIN_SLOTS || capacity > UINT32_MAX) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    /* topic 标识必须匹配，且 ring 已由 daemon 发布为就绪。 */
    if (ring->topic_hash != plx_internal_topic_hash(topic) ||
        memchr(ring->topic, '\0', sizeof(ring->topic)) == NULL ||
        strcmp(ring->topic, topic) != 0 ||
        atomic_load_explicit(&ring->state, memory_order_acquire) != PLX_SHM_RING_READY) {
        result = PLX_ERR_PROTO;
    }

out:
    return result;
}

/* 判断客户端缓存的 topic 映射是否仍指向 daemon 当前代际。 */
static bool plx_shm_topic_ready(const plx_shm_topic_t *entry)
{
    return entry != NULL && entry->ring != NULL &&
           atomic_load_explicit(&entry->ring->state, memory_order_acquire) ==
               PLX_SHM_RING_READY &&
           atomic_load_explicit(&entry->ring->generation, memory_order_acquire) ==
               entry->generation;
}

/* 在已初始化 topic 链表中查找精确字符串。 */
static plx_shm_topic_t *plx_shm_find_topic(plx_shm_state_t *state,
                                           const char *topic)
{
    plx_shm_topic_t *entry = NULL;

    entry = state->topics;
    while (entry != NULL) {
        if (strcmp(entry->topic, topic) == 0) {
            goto out;
        }
        entry = entry->next;
    }

out:
    return entry;
}

/* 建立进程级控制连接；已有连接时直接复用。 */
static int plx_shm_control_connect(plx_shm_state_t *state)
{
    struct sockaddr_un address;
    struct timeval timeout;
    char path[sizeof(address.sun_path)];
    int fd = -1;
    int rv = 0;
    int result = PLX_OK;

    if (state->control_fd >= 0) {
        goto out;
    }
    (void)memset(&address, 0, sizeof(address)); /* 返回值仅为目标地址。 */
    (void)memset(&timeout, 0, sizeof(timeout)); /* 返回值仅为目标地址。 */
    (void)memset(path, 0, sizeof(path)); /* 返回值仅为目标地址。 */
    result = plx_shm_format_name(path, sizeof(path), PLXD_SOCKET_PATH_FORMAT);
    if (result != PLX_OK) {
        goto out;
    }
    fd = socket(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0);
    if (fd < 0) {
        result = PLX_ERR_IO;
        goto out;
    }
    timeout.tv_sec = PLXD_CONTROL_TIMEOUT_SEC;
    rv = setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    if (rv < 0) {
        result = PLX_ERR_IO;
        goto close_fail;
    }
    rv = setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
    if (rv < 0) {
        result = PLX_ERR_IO;
        goto close_fail;
    }
    address.sun_family = AF_UNIX;
    (void)memcpy(address.sun_path, path, strlen(path) + 1u); /* 返回值仅为目标地址。 */
    do {
        rv = connect(fd, (struct sockaddr *)&address, sizeof(address));
    } while (rv < 0 && errno == EINTR);
    if (rv < 0) {
        result = PLX_ERR_IO;
        goto close_fail;
    }
    state->control_fd = fd;
    fd = -1;
    goto out;

close_fail:
    rv = close(fd);
    (void)rv; /* 保留原始连接错误。 */
out:
    return result;
}

/* 关闭控制连接；daemon 据此释放本进程注册的全部 topic。 */
static void plx_shm_control_close(plx_shm_state_t *state)
{
    int rv = 0;

    if (state->control_fd >= 0) {
        do {
            rv = close(state->control_fd);
        } while (rv < 0 && errno == EINTR);
        state->control_fd = -1;
    }
    /* 连接 ID 随连接失效：旧映射不得再使用旧 ID 写等待位图或槽 claim。 */
    state->connection_known = false;
}

/* 通过进程级 SOCK_SEQPACKET 控制连接申请固定 topic 区域。 */
static int plx_shm_request_topic(plx_shm_state_t *state, const char *topic,
                                 size_t max_size,
                                 plxd_init_response_t *response)
{
    plxd_init_request_t request;
    ssize_t io_size = 0;
    int result = PLX_OK;

    (void)memset(&request, 0, sizeof(request)); /* 返回值仅为目标地址。 */
    (void)memset(response, 0, sizeof(*response)); /* 返回值仅为目标地址。 */
    request.magic = PLX_SHM_PROTOCOL_MAGIC;
    request.version = PLX_SHM_PROTOCOL_VERSION;
    request.request_size = sizeof(request);
    request.operation = PLXD_OP_INIT_TOPIC;
    request.max_size = max_size;
    (void)memcpy(request.topic, topic, strlen(topic) + 1u); /* 返回值仅为目标地址。 */
    result = plx_shm_control_connect(state);
    if (result != PLX_OK) {
        goto out;
    }
    do {
        io_size = send(state->control_fd, &request, sizeof(request), MSG_NOSIGNAL);
    } while (io_size < 0 && errno == EINTR);
    if (io_size != (ssize_t)sizeof(request)) {
        result = PLX_ERR_IO;
        goto close_fail;
    }
    do {
        io_size = recv(state->control_fd, response, sizeof(*response), MSG_TRUNC);
    } while (io_size < 0 && errno == EINTR);
    if (io_size != (ssize_t)sizeof(*response) ||
        response->magic != PLX_SHM_PROTOCOL_MAGIC ||
        response->version != PLX_SHM_PROTOCOL_VERSION ||
        response->response_size != sizeof(*response) || response->status > 0 ||
        response->connection_id >= PLX_SHM_MAX_CONNECTIONS) {
        result = PLX_ERR_PROTO;
        goto close_fail;
    }
    /* 连接 ID 随控制连接变化，每次成功响应都刷新，供等待位图和槽 owner 使用。 */
    state->connection_id = (uint32_t)response->connection_id;
    state->connection_known = true;
    result = response->status;
    goto out;

close_fail:
    /* 控制面失败一律让上下文失效，调用方必须重新 plx_open，避免旧 ID 继续写共享内存。 */
    state->invalid = true;
    plx_shm_control_close(state);
out:
    return result;
}

/* 申请并映射一个固定 topic 区域，加入上下文缓存。 */
static int plx_shm_map_topic(plx_ctx_t *plx, const char *topic, size_t max_size)
{
    plx_shm_state_t *state = plx->backend_state;
    plxd_init_response_t response;
    plx_shm_topic_t *entry = NULL;
    struct stat info;
    plx_shm_ring_t *ring = MAP_FAILED;
    char arena_name[PLX_SHM_NAME_SIZE];
    size_t page_size = 0u;
    size_t mapping_size = 0u;
    off_t mapping_offset = 0;
    uint64_t expected_capacity = 0u;
    int rv = 0;
    int result = PLX_OK;

    (void)memset(&response, 0, sizeof(response)); /* 返回值仅为目标地址。 */
    (void)memset(&info, 0, sizeof(info)); /* 返回值仅为目标地址。 */
    (void)memset(arena_name, 0, sizeof(arena_name)); /* 返回值仅为目标地址。 */
    result = plx_shm_request_topic(state, topic, max_size, &response);
    if (result != PLX_OK) {
        goto out;
    }
    result = plx_shm_page_size(&page_size);
    if (result != PLX_OK) {
        goto out;
    }
    if (response.region_size < max_size ||
        response.region_size < sizeof(plx_shm_ring_t) ||
        response.region_size % page_size != 0u || response.offset % page_size != 0u ||
        response.offset > (uint64_t)INT64_MAX) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    mapping_offset = (off_t)response.offset;
    if (mapping_offset < 0 || (uint64_t)mapping_offset != response.offset) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    expected_capacity = (response.region_size - sizeof(plx_shm_ring_t)) /
                        sizeof(plx_shm_slot_t);
    if (expected_capacity != response.capacity || response.capacity < PLX_SHM_MIN_SLOTS) {
        result = PLX_ERR_PROTO;
        goto out;
    }
#if SIZE_MAX < UINT64_MAX
    if (response.region_size > (uint64_t)SIZE_MAX) {
        result = PLX_ERR_PROTO;
        goto out;
    }
#endif
    mapping_size = (size_t)response.region_size;
    if (state->arena_fd < 0) {
        result = plx_shm_format_name(arena_name, sizeof(arena_name), PLXD_SHM_NAME_FORMAT);
        if (result != PLX_OK) {
            goto out;
        }
        state->arena_fd = shm_open(arena_name, O_RDWR | O_CLOEXEC, 0600);
        if (state->arena_fd < 0) {
            result = PLX_ERR_IO;
            goto out;
        }
    }
    rv = fstat(state->arena_fd, &info);
    if (rv < 0 || info.st_size < 0 || response.offset > UINT64_MAX - response.region_size ||
        (uint64_t)info.st_size < response.offset + response.region_size) {
        result = PLX_ERR_IO;
        goto out;
    }
    ring = mmap(NULL, mapping_size, PROT_READ | PROT_WRITE, MAP_SHARED,
                state->arena_fd, mapping_offset);
    if (ring == MAP_FAILED) {
        ring = NULL;
        result = PLX_ERR_IO;
        goto out;
    }
    result = plx_shm_validate(ring, response.region_size, response.capacity, topic);
    if (result != PLX_OK) {
        goto map_fail;
    }
    entry = calloc(1u, sizeof(*entry));
    if (entry == NULL) {
        result = PLX_ERR_NOMEM;
        goto map_fail;
    }
    (void)memcpy(entry->topic, topic, strlen(topic) + 1u); /* 返回值仅为目标地址。 */
    entry->requested_size = max_size;
    entry->offset = response.offset;
    entry->region_size = response.region_size;
    entry->capacity = response.capacity;
    entry->generation = atomic_load_explicit(&ring->generation,
                                             memory_order_acquire);
    entry->ring = ring;
    entry->next = state->topics;
    state->topics = entry;
    goto out;

map_fail:
    rv = munmap(ring, mapping_size);
    (void)rv; /* 映射失败路径不覆盖首个错误。 */
out:
    return result;
}

/* 预留一个单调写位置，不依赖订阅者游标。 */
/*
 * 功能：为最新值写入预留一个单调位置。
 * 入参 ring：目标 topic ring。
 * 出参 position：返回预留的逻辑位置。
 * 返回值：成功 PLX_OK，位置序号耗尽返回 PLX_ERR_IO。
 * 备注：发布路径不依赖订阅者游标，也不做容量背压；预留只代表占位，未提交前读者不可见。
 */
static int plx_shm_reserve(plx_shm_ring_t *ring, uint64_t *position)
{
    int result = PLX_OK;

    *position = atomic_fetch_add_explicit(&ring->reserve_pos, 1u,
                                          memory_order_acq_rel);
    if (*position >= PLX_SHM_CLAIM_POS_MASK) {
        /* 48 位位置序号耗尽；实际不可达，保留为显式失败而不是静默回绕。 */
        result = PLX_ERR_IO;
    }
    return result;
}

/*
 * 功能：独占一个消息槽并写入 payload，失败时返回 false 由调用方换位置重试。
 * 入参 ring：目标 topic ring。
 * 入参 owner：本连接 ID，写入 claim 的 owner 字段，崩溃后由 daemon 回收。
 * 入参 position：已预留的逻辑位置。
 * 入参 data / len：payload。
 * 出参 committed：成功时返回 true。
 * 返回值：成功 PLX_OK；参数越界返回 PLX_ERR_INVAL。
 * 备注：占槽条件是“槽位当前没有写者，且槽内位置严格早于本次位置”。
 *       因此仍被暂停/崩溃写者独占的槽、以及已被更新一圈写入的槽都会被拒绝，
 *       暂停写者恢复后不会覆盖新数据；被放弃的预留位置也不会让后续圈次卡死。
 */
static int plx_shm_claim_and_fill(plx_shm_ring_t *ring, uint32_t owner,
                                  uint64_t position, const void *data,
                                  size_t len, bool *committed)
{
    plx_shm_slot_t *slots = (plx_shm_slot_t *)(ring + 1);
    plx_shm_slot_t *slot = &slots[position % ring->capacity];
    uint64_t desired = PLX_SHM_CLAIM_WRITING |
                       ((uint64_t)owner << PLX_SHM_CLAIM_OWNER_SHIFT) |
                       (position + 1u);
    uint64_t claim = 0u;
    uint64_t stored = 0u;
    uint64_t word = 0u;
    size_t words = 0u;
    size_t index = 0u;
    unsigned attempt = 0u;
    bool claimed = false;
    int result = PLX_OK;

    *committed = false;
    if (len > PLX_MAX_PAYLOAD) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    claim = atomic_load_explicit(&slot->claim, memory_order_acquire);
    for (attempt = 0u; attempt < PLX_SHM_CLAIM_RETRIES; attempt++) {
        uint64_t committed = 0u;

        if ((claim & PLX_SHM_CLAIM_WRITING) != 0u) {
            goto out; /* 槽位仍被其他写者独占。 */
        }
        stored = claim & PLX_SHM_CLAIM_POS_MASK;
        if (stored != 0u && stored > position) {
            goto out; /* 槽内位置不早于本次位置：属于更新一圈，不得回写旧数据。 */
        }
        /* 只允许覆盖“空槽”或“槽内已完成位置严格早于 committed_pos”的槽，
         * 从而保护最后一个已提交样本（committed_pos - 1）不被绕回覆盖。 */
        committed = atomic_load_explicit(&ring->committed_pos, memory_order_acquire);
        if (stored != 0u && stored >= committed) {
            goto out;
        }
        if (atomic_compare_exchange_weak_explicit(&slot->claim, &claim, desired,
                memory_order_acq_rel, memory_order_acquire)) {
            claimed = true;
            break;
        }
    }
    if (!claimed) {
        goto out; /* CAS 争用超过重试上限。 */
    }
    PLX_TEST_HOOK(PLX_TEST_STAGE_CLAIMED, position);
    /* payload 用 relaxed 原子字写入，写前补 release fence 与读侧 acquire fence 配对。 */
    atomic_thread_fence(memory_order_release);
    words = (len + sizeof(uint64_t) - 1u) / sizeof(uint64_t);
    for (index = 0u; index < words; index++) {
        (void)memset(&word, 0, sizeof(word)); /* 返回值仅为目标地址。 */
        (void)memcpy(&word, (const uint8_t *)data + index * sizeof(uint64_t),
                     len - index * sizeof(uint64_t) >= sizeof(uint64_t) ?
                     sizeof(uint64_t) : len - index * sizeof(uint64_t));
        atomic_store_explicit(&slot->payload[index], word, memory_order_relaxed);
    }
    atomic_store_explicit(&slot->payload_len, (uint32_t)len, memory_order_release);
    /* 清 WRITING 即提交；owner 位保留，仅用于崩溃回收时识别归属。 */
    atomic_store_explicit(&slot->claim, desired & ~PLX_SHM_CLAIM_WRITING,
                          memory_order_release);
    PLX_TEST_HOOK(PLX_TEST_STAGE_SLOT_COMMITTED, position);
    *committed = true;

out:
    return result;
}

/* 把已提交位置单调推进到 next，绝不回退。 */
static void plx_shm_commit_advance(plx_shm_ring_t *ring, uint64_t next)
{
    uint64_t current = atomic_load_explicit(&ring->committed_pos,
                                            memory_order_acquire);

    while (next > current) {
        if (atomic_compare_exchange_weak_explicit(&ring->committed_pos, &current,
                next, memory_order_acq_rel, memory_order_acquire)) {
            break;
        }
    }
}

/* 从订阅对应的 ring 读取当前最新已提交 payload，复制到本地后同步回调。 */
static int plx_shm_receive(plx_subscription_t *subscription, bool *received)
{
    plx_backend_sub_t *binding = subscription->backend;
    plx_shm_ring_t *ring = NULL;
    plx_shm_slot_t *slots = NULL;
    plx_shm_slot_t *slot = NULL;
    plx_msg_t message;
    uint8_t payload_copy[PLX_MAX_PAYLOAD];
    uint64_t position = 0;
    uint64_t committed = 0;
    uint64_t target = 0;
    uint64_t claim = 0;
    uint64_t claim_after = 0;
    uint64_t word = 0;
    uint32_t payload_len = 0u;
    size_t words = 0u;
    size_t index = 0u;
    int result = PLX_OK;

    *received = false;
    (void)memset(&message, 0, sizeof(message)); /* 返回值仅为目标地址。 */
    if (binding == NULL || binding->topic == NULL) {
        result = PLX_ERR_NOTFOUND;
        goto out;
    }
    if (!plx_shm_topic_ready(binding->topic)) {
        result = PLX_ERR_NOTFOUND;
        goto out;
    }
    ring = binding->topic->ring;
    slots = (plx_shm_slot_t *)(ring + 1);
    /* 游标是本订阅私有的本地状态，共享内存不再保存任何读位置。 */
    position = binding->cursor;
    /* 只从已提交点读：预留但未提交的位置不可见，最新位置也不会倒退。 */
    committed = atomic_load_explicit(&ring->committed_pos, memory_order_acquire);
    if (position >= committed) {
        goto out;
    }
    target = committed - 1u;
    slot = &slots[target % ring->capacity];
    claim = atomic_load_explicit(&slot->claim, memory_order_acquire);
    if ((claim & PLX_SHM_CLAIM_WRITING) != 0u ||
        (claim & PLX_SHM_CLAIM_POS_MASK) != target + 1u) {
        /* 该位置尚未提交，或槽位已被更新一圈的写者占用。 */
        goto out;
    }
    payload_len = atomic_load_explicit(&slot->payload_len, memory_order_acquire);
    if (payload_len > PLX_MAX_PAYLOAD) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    /* 按 64 位原子字读取，避免与并发写者的写入形成数据竞争。 */
    words = (payload_len + sizeof(uint64_t) - 1u) / sizeof(uint64_t);
    for (index = 0u; index < words; index++) {
        word = atomic_load_explicit(&slot->payload[index], memory_order_relaxed);
        (void)memcpy(payload_copy + index * sizeof(uint64_t), &word,
                     sizeof(word)); /* 返回值仅为目标地址。 */
    }
    atomic_thread_fence(memory_order_acquire);
    claim_after = atomic_load_explicit(&slot->claim, memory_order_acquire);
    if (claim_after != claim) {
        /* 读取期间槽位被覆盖或进入写入中状态，丢弃本次读取。 */
        goto out;
    }
    message.topic = subscription->topic;
    message.data = payload_copy;
    message.len = payload_len;
    subscription->callback(&message, subscription->user_data);
    binding->cursor = committed;
    *received = true;
    result = PLX_OK;

out:
    return result;
}

/*
 * 功能：轮转扫描上下文内全部订阅，把最新值同步交给回调。
 * 入参 plx：已登记订阅的上下文。
 * 出参 handled：累计已交付条数，达到 PLX_POLL_BATCH 后停止扫描。
 * 返回值：成功 PLX_OK，订阅读取失败返回负数。
 * 备注：每轮从 poll_start 继续，避免前序订阅持续有数据时后排订阅饥饿；
 *       已满批或本轮没有扫描任何订阅时不推进轮转起点。
 */
static int plx_shm_scan(plx_ctx_t *plx, uint32_t *handled)
{
    plx_subscription_t *order[PLX_MAX_SUBSCRIPTIONS];
    plx_subscription_t *subscription = NULL;
    size_t count = 0u;
    size_t index = 0u;
    size_t start = 0u;
    bool received = false;
    int result = PLX_OK;

    if (*handled >= PLX_POLL_BATCH) {
        goto out;
    }
    for (subscription = plx->subscriptions;
         subscription != NULL && count < PLX_MAX_SUBSCRIPTIONS;
         subscription = subscription->next) {
        order[count] = subscription;
        count++;
    }
    if (count == 0u) {
        goto out;
    }
    start = plx->poll_start % count;
    for (index = 0u; index < count && *handled < PLX_POLL_BATCH; index++) {
        subscription = order[(start + index) % count];
        result = plx_shm_receive(subscription, &received);
        if (result != PLX_OK) {
            goto out;
        }
        if (received) {
            (*handled)++;
        }
    }
    if (index > 0u) {
        plx->poll_start = (start + index) % count;
    }

out:
    return result;
}

/* 计算有限等待的单调时钟截止点。 */
static int plx_shm_deadline(int timeout_ms, struct timespec *deadline)
{
    int rv = 0;
    int result = PLX_OK;

    rv = clock_gettime(CLOCK_MONOTONIC, deadline);
    if (rv < 0) {
        result = PLX_ERR_IO;
        goto out;
    }
    deadline->tv_sec += timeout_ms / 1000;
    deadline->tv_nsec += (long)(timeout_ms % 1000) * 1000000L;
    if (deadline->tv_nsec >= 1000000000L) {
        deadline->tv_sec++;
        deadline->tv_nsec -= 1000000000L;
    }

out:
    return result;
}

/* 计算距截止点的剩余时间。 */
static int plx_shm_remaining(const struct timespec *deadline,
                             struct timespec *remaining, bool *expired)
{
    struct timespec now;
    int rv = 0;
    int result = PLX_OK;

    (void)memset(&now, 0, sizeof(now)); /* 返回值仅为目标地址。 */
    rv = clock_gettime(CLOCK_MONOTONIC, &now);
    if (rv < 0) {
        result = PLX_ERR_IO;
        goto out;
    }
    remaining->tv_sec = deadline->tv_sec - now.tv_sec;
    remaining->tv_nsec = deadline->tv_nsec - now.tv_nsec;
    if (remaining->tv_nsec < 0) {
        remaining->tv_sec--;
        remaining->tv_nsec += 1000000000L;
    }
    if (remaining->tv_sec < 0 ||
        (remaining->tv_sec == 0 && remaining->tv_nsec <= 0)) {
        *expired = true;
    }

out:
    return result;
}

/*
 * 功能：初始化共享后端的空 topic 缓存。
 * 入参 plx：公共上下文。
 * 返回值：成功 PLX_OK，内存不足 PLX_ERR_NOMEM。
 * 备注：此阶段不连接 daemon，首次 topic_init 才申请区域。
 */
int plx_backend_init(plx_ctx_t *plx)
{
    plx_shm_state_t *state = NULL;
    int result = PLX_OK;

    state = calloc(1u, sizeof(*state));
    if (state == NULL) {
        result = PLX_ERR_NOMEM;
        goto out;
    }
    state->arena_fd = -1;
    state->control_fd = -1;
    plx->backend_state = state;

out:
    return result;
}

/*
 * 功能：释放订阅、所有 topic 映射和全局 arena fd。
 * 入参 plx：公共上下文。
 * 返回值：无。
 * 备注：topic 固定区域由 daemon 统一回收，客户端不得 shm_unlink。
 */
void plx_backend_destroy(plx_ctx_t *plx)
{
    plx_shm_state_t *state = plx->backend_state;
    plx_shm_topic_t *entry = NULL;
    plx_shm_topic_t *next = NULL;
    int rv = 0;

    if (state == NULL) {
        goto out;
    }
    entry = state->topics;
    while (entry != NULL) {
        next = entry->next;
        rv = munmap(entry->ring, (size_t)entry->region_size);
        (void)rv; /* 继续释放剩余 topic。 */
        free(entry);
        entry = next;
    }
    state->topics = NULL;
    plx_shm_control_close(state);
    if (state->arena_fd >= 0) {
        rv = close(state->arena_fd);
        (void)rv; /* close 无错误返回通道。 */
        state->arena_fd = -1;
    }
    free(state);
    plx->backend_state = NULL;

out:
    return;
}

/*
 * 功能：检查共享后端私有状态。
 * 入参 plx：公共上下文。
 * 返回值：状态有效返回 PLX_OK，否则 PLX_ERR_IO。
 * 备注：全局 arena 的正常生命周期由 daemon 保证。
 */
int plx_backend_check(plx_ctx_t *plx)
{
    int result = PLX_OK;

    if (plx->backend_state == NULL) {
        result = PLX_ERR_IO;
    }
    return result;
}

/*
 * 功能：向 daemon 申请并缓存一个固定 topic 写入区域。
 * 入参 plx：公共上下文。
 * 入参 topic：完整主题字符串。
 * 入参 max_size：topic 整个 ring 区域的总字节上限。
 * 返回值：成功 PLX_OK，容量不一致或 daemon/映射失败返回负数。
 * 备注：重复初始化不得改变大小，区域只按页分配一次，永不动态扩容。
 */
int plx_backend_topic_init(plx_ctx_t *plx, const char *topic, size_t max_size)
{
    plx_shm_state_t *state = plx->backend_state;
    plx_shm_topic_t *entry = NULL;
    int result = PLX_OK;

    if (state == NULL || state->invalid) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    entry = plx_shm_find_topic(state, topic);
    if (entry != NULL) {
        if (entry->requested_size != max_size) {
            result = PLX_ERR_INVAL;
        } else if (!plx_shm_topic_ready(entry)) {
            result = PLX_ERR_NOTFOUND;
        }
        goto out;
    }
    result = plx_shm_map_topic(plx, topic, max_size);

out:
    return result;
}

/*
 * 功能：向 daemon 分配的 topic ring 发布原始字节。
 * 入参 plx：已执行对应 topic_init 的上下文。
 * 入参 topic：已经缓存的精确主题。
 * 入参 data：payload 地址。
 * 入参 len：payload 长度。
 * 返回值：成功 PLX_OK，未初始化 NOTFOUND，其他失败为负数。
 * 备注：发布路径不 shm_open/mmap、不 flock、不 futex，业务数据不经过 daemon 或 socket。
 */
int plx_backend_pub(plx_ctx_t *plx, const char *topic, const void *data,
                    size_t len)
{
    plx_shm_state_t *state = plx->backend_state;
    plx_shm_topic_t *entry = NULL;
    plx_shm_ring_t *ring = NULL;
    uint64_t position = 0u;
    unsigned attempt = 0u;
    bool committed = false;
    int result = PLX_OK;

    entry = plx_shm_find_topic(state, topic);
    if (!plx_shm_topic_ready(entry)) {
        result = PLX_ERR_NOTFOUND;
        goto out;
    }
    if (len > PLX_MAX_PAYLOAD || (len > 0u && data == NULL)) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    if (!plx_shm_state_ok(state) || !state->connection_known) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    ring = entry->ring;
    for (attempt = 0u; attempt < PLX_SHM_PUB_ATTEMPTS; attempt++) {
        result = plx_shm_reserve(ring, &position);
        if (result != PLX_OK) {
            goto out;
        }
        PLX_TEST_HOOK(PLX_TEST_STAGE_RESERVED, position);
        result = plx_shm_claim_and_fill(ring, state->connection_id, position,
                                        data, len, &committed);
        if (result != PLX_OK) {
            goto out;
        }
        if (committed) {
            break;
        }
        /* 槽位仍被暂停/崩溃写者占用，或已被更新一圈占用：换新位置重试。 */
    }
    if (!committed) {
        result = PLX_ERR_BUSY;
        goto out;
    }
    plx_shm_commit_advance(ring, position + 1u);
    PLX_TEST_HOOK(PLX_TEST_STAGE_COMMITTED, position);
    /* 门铃单调递增，daemon 只在本 topic dirty 时唤醒；发布热路径无系统调用。
     * wake_seq 只作 publishes 统计，真正的 futex 等待字是 doorbell。 */
    (void)atomic_fetch_add_explicit(&ring->wake_seq, 1u, memory_order_release);
    (void)atomic_fetch_add_explicit(&ring->doorbell, 1u, memory_order_release);
    atomic_store_explicit(&ring->dirty, 1u, memory_order_release);

out:
    return result;
}

/*
 * 功能：为订阅绑定 topic 并初始化进程本地读游标。
 * 入参 plx：公共层已写入 topic 与回调的上下文。
 * 返回值：成功 PLX_OK，未初始化 NOTFOUND，内存不足 PLX_ERR_NOMEM。
 * 备注：不再申请共享订阅槽，也不再加锁；游标从当前已提交位置开始，不接收历史消息。
 */
int plx_backend_subscribe(plx_ctx_t *plx, plx_subscription_t *subscription)
{
    plx_shm_state_t *state = plx->backend_state;
    plx_shm_topic_t *topic_entry = NULL;
    plx_backend_sub_t *binding = NULL;
    plx_shm_ring_t *ring = NULL;
    int result = PLX_OK;

    if (state == NULL || subscription == NULL) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    topic_entry = plx_shm_find_topic(state, subscription->topic);
    if (!plx_shm_topic_ready(topic_entry)) {
        result = PLX_ERR_NOTFOUND;
        goto out;
    }
    if (!plx_shm_state_ok(state) || !state->connection_known) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    binding = calloc(1u, sizeof(*binding));
    if (binding == NULL) {
        result = PLX_ERR_NOMEM;
        goto out;
    }
    ring = topic_entry->ring;
    binding->topic = topic_entry;
    /* 新订阅与重订都从当前已提交位置起步，保证不读历史，也不读未提交位置。 */
    binding->cursor = atomic_load_explicit(&ring->committed_pos,
                                           memory_order_acquire);
    subscription->backend = binding;
    binding = NULL;

out:
    free(binding);
    return result;
}

/*
 * 功能：释放订阅的本地绑定，保留 daemon 分配的 topic 区域供后续使用。
 * 入参 plx：持有有效订阅的上下文。
 * 返回值：成功 PLX_OK，状态非法返回负数。
 * 备注：共享内存中没有需要回收的订阅状态；异常退出也不遗留槽位。
 */
int plx_backend_unsubscribe(plx_ctx_t *plx, plx_subscription_t *subscription)
{
    plx_shm_state_t *state = plx->backend_state;
    plx_backend_sub_t *binding = NULL;
    int result = PLX_OK;

    if (state == NULL || subscription == NULL) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    binding = subscription->backend;
    if (binding == NULL || binding->topic == NULL) {
        result = PLX_ERR_NOTFOUND;
        goto out;
    }
    subscription->backend = NULL;
    free(binding);
    binding = NULL;

out:
    return result;
}

/*
 * 功能：读取 topic 的发布、通知和唤醒统计。
 * 入参 plx：已打开上下文。
 * 入参 topic：已初始化的 topic。
 * 出参 stats：调用方提供且 size 匹配的统计结构。
 * 返回值：成功 PLX_OK，参数非法 PLX_ERR_INVAL，topic 未初始化 PLX_ERR_NOTFOUND。
 * 备注：计数均为共享内存原子变量，读取不阻塞发布或通知路径。
 */
int plx_backend_topic_stats(plx_ctx_t *plx, const char *topic,
                            plx_topic_stats_t *stats)
{
    plx_shm_state_t *state = NULL;
    plx_shm_topic_t *entry = NULL;
    plx_shm_ring_t *ring = NULL;
    int result = PLX_OK;

    if (plx == NULL || topic == NULL || stats == NULL ||
        stats->size != sizeof(*stats)) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    state = plx->backend_state;
    if (state == NULL) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    if (!plx_shm_state_ok(state)) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    entry = plx_shm_find_topic(state, topic);
    if (!plx_shm_topic_ready(entry)) {
        result = PLX_ERR_NOTFOUND;
        goto out;
    }
    ring = entry->ring;
    stats->waiters = plx_shm_waiter_total(ring);
    stats->publishes = atomic_load_explicit(&ring->wake_seq,
                                            memory_order_acquire);
    stats->notifications = atomic_load_explicit(&ring->notify_count,
                                                memory_order_acquire);
    stats->wakes = atomic_load_explicit(&ring->wake_calls,
                                        memory_order_acquire);

out:
    return result;
}

/*
 * 功能：等待 futex 或读取共享 ring，并在调用线程同步执行回调。
 * 入参 plx：持有本地订阅的上下文。
 * 入参 timeout_ms：正数有限等待，0 非阻塞，-1 持续等待。
 * 返回值：处理至少一条返回 1，超时 0，协议或系统错误为负数。
 * 备注：每次最多处理 PLX_POLL_BATCH 条，EINTR 使用原截止点重试；
 *       一旦交付过数据立即返回，不再补扫或进入阻塞等待；扫描起点按订阅轮转。
 *       等待登记使用连接位图并在本地上引用计数，所有退出路径都会清位；
 *       同一上下文的并发 poll 不受支持（回调与游标都不做并发保护），
 *       但位图按引用计数清位，不会因为并发 poll 提前撤销其他等待者的唤醒。
 */
int plx_backend_poll(plx_ctx_t *plx, int timeout_ms)
{
    plx_shm_state_t *state = plx->backend_state;
    plx_subscription_t *subscription = NULL;
    plx_backend_sub_t *binding = NULL;
    plx_shm_ring_t *ring = NULL;
    plx_shm_ring_t *wait_rings[PLX_MAX_SUBSCRIPTIONS];
    struct futex_waitv waitv[PLX_MAX_SUBSCRIPTIONS];
    uint32_t wait_values[PLX_MAX_SUBSCRIPTIONS];
    struct timespec deadline;
    struct timespec remaining;
    struct timespec slice;
    const struct timespec *wait_timeout = NULL;
    uint32_t handled = 0u;
    size_t wait_count = 0u;
    size_t ring_index = 0u;
    bool waitv_supported = true;
    bool duplicate = false;
    bool expired = false;
    bool waiting = false;
    bool guarded = false;
    int guard_expected = 0;
    long rv = 0;
    int result = PLX_OK;

    if (state == NULL || plx->subscriptions == NULL) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    if (!plx_shm_state_ok(state)) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    /* 重入与并发 poll 一律拒绝：回调游标与等待位图都不做并发保护。 */
    if (!atomic_compare_exchange_strong_explicit(&plx->poll_guard,
            &guard_expected, 1, memory_order_acq_rel, memory_order_acquire)) {
        result = PLX_ERR_BUSY;
        goto out;
    }
    guarded = true;
    (void)memset(&deadline, 0, sizeof(deadline)); /* 返回值仅为目标地址。 */
    (void)memset(&remaining, 0, sizeof(remaining)); /* 返回值仅为目标地址。 */
    (void)memset(&slice, 0, sizeof(slice)); /* 返回值仅为目标地址。 */
    slice.tv_nsec = 10L * 1000L * 1000L;
    if (timeout_ms > 0) {
        result = plx_shm_deadline(timeout_ms, &deadline);
        if (result != PLX_OK) {
            goto out;
        }
    }
    for (;;) {
        result = plx_shm_scan(plx, &handled);
        if (result != PLX_OK) {
            goto out;
        }
        if (handled > 0u) {
            /* 已交付数据：立即返回，不再补扫，也不再进入阻塞等待。 */
            result = 1;
            goto out;
        }
        if (timeout_ms == 0) {
            result = 0;
            goto out;
        }

        /* 收集本次等待涉及的唯一 topic ring，供等待位图和 futex_waitv 使用。 */
        wait_count = 0u;
        for (subscription = plx->subscriptions;
             subscription != NULL;
             subscription = subscription->next) {
            binding = subscription->backend;
            if (binding == NULL) {
                continue;
            }
            ring = binding->topic->ring;
            duplicate = false;
            for (ring_index = 0u; ring_index < wait_count; ring_index++) {
                if (wait_rings[ring_index] == ring) {
                    duplicate = true;
                    break;
                }
            }
            if (!duplicate) {
                wait_rings[wait_count] = ring;
                wait_count++;
            }
        }
        if (wait_count == 0u) {
            result = handled > 0u ? 1 : 0;
            goto out;
        }
        for (ring_index = 0u; ring_index < wait_count; ring_index++) {
            plx_shm_waiter_enter(state, wait_rings[ring_index]);
        }
        waiting = true;
        for (ring_index = 0u; ring_index < wait_count; ring_index++) {
            wait_values[ring_index] = atomic_load_explicit(
                &wait_rings[ring_index]->doorbell, memory_order_acquire);
        }
        result = plx_shm_scan(plx, &handled);
        if (result != PLX_OK) {
            goto out;
        }
        if (handled > 0u) {
            for (ring_index = 0u; ring_index < wait_count; ring_index++) {
                plx_shm_waiter_leave(state, wait_rings[ring_index]);
            }
            waiting = false;
            continue;
        }
        wait_timeout = NULL;
        if (timeout_ms > 0) {
            expired = false;
            result = plx_shm_remaining(&deadline, &remaining, &expired);
            if (result != PLX_OK) {
                goto out;
            }
            if (expired) {
                result = handled > 0u ? 1 : 0;
                goto out;
            }
            wait_timeout = &remaining;
        }
        PLX_TEST_HOOK(PLX_TEST_STAGE_PRE_WAIT, 0u);
        if (wait_count == 1u) {
            rv = syscall(SYS_futex,
                         (uint32_t *)(void *)&wait_rings[0]->doorbell,
                         FUTEX_WAIT, wait_values[0], wait_timeout, NULL, 0);
        } else if (waitv_supported) {
            for (ring_index = 0u; ring_index < wait_count; ring_index++) {
                waitv[ring_index].val = wait_values[ring_index];
                waitv[ring_index].uaddr = (uint64_t)(uintptr_t)
                    (uint32_t *)(void *)&wait_rings[ring_index]->doorbell;
                waitv[ring_index].flags = FUTEX_32;
                waitv[ring_index].__reserved = 0u;
            }
            /* futex_waitv 的 timeout 是绝对截止时间，第 5 个系统调用参数是 clockid；
             * 必须传 CLOCK_MONOTONIC 才能与 plx_shm_deadline 的时钟一致。 */
            rv = syscall(SYS_futex_waitv, waitv, (unsigned int)wait_count,
                         0u, timeout_ms > 0 ? &deadline : NULL,
                         CLOCK_MONOTONIC);
            if (rv < 0 && (errno == ENOSYS || errno == EINVAL)) {
                /* 旧内核或非 32 位 futex 场景，下一轮退化为首 ring 短超时等待。 */
                waitv_supported = false;
                rv = 0;
            }
        } else {
            if (wait_timeout == NULL ||
                remaining.tv_sec > 0 ||
                remaining.tv_nsec > slice.tv_nsec) {
                wait_timeout = &slice;
            }
            rv = syscall(SYS_futex,
                         (uint32_t *)(void *)&wait_rings[0]->doorbell,
                         FUTEX_WAIT, wait_values[0], wait_timeout, NULL, 0);
        }
        for (ring_index = 0u; ring_index < wait_count; ring_index++) {
            plx_shm_waiter_leave(state, wait_rings[ring_index]);
        }
        waiting = false;
        /* futex_waitv 成功时返回被唤醒元素下标（0..n-1），只有调用失败才看 errno。 */
        if (rv >= 0 || errno == EAGAIN || errno == EINTR) {
            continue;
        }
        if (errno == ETIMEDOUT) {
            if (timeout_ms > 0) {
                expired = false;
                result = plx_shm_remaining(&deadline, &remaining, &expired);
                if (result != PLX_OK) {
                    goto out;
                }
                if (expired) {
                    result = handled > 0u ? 1 : 0;
                    goto out;
                }
            }
            continue;
        }
        result = PLX_ERR_IO;
        goto out;
    }

out:
    /* 任何退出路径都必须撤销等待登记，避免 daemon 持续做无效唤醒。 */
    if (waiting) {
        for (ring_index = 0u; ring_index < wait_count; ring_index++) {
            plx_shm_waiter_leave(state, wait_rings[ring_index]);
        }
    }
    if (guarded) {
        atomic_store_explicit(&plx->poll_guard, 0, memory_order_release);
    }
    return result;
}
