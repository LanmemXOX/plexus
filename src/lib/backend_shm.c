/*
 * 创建日期: 2026-11-11
 * 功能: 由 plexusd 分配全局 arena 的共享内存发布订阅后端（本分支唯一实现）。
 * 历史:
 *   2026-11-12 移除 io_uring 和 AF_UNIX 数据面，改为共享 ring 与 futex。
 *   2026-11-13 改为 daemon 按页分配固定 topic 区域，控制面仅申请空间。
 *   2026-11-24 仅唤醒睡眠订阅者，消息槽直接保存 payload 并隔离热点行。
 *   2026-11-26 裁剪为只保留共享内存后端，文件更名为 backend_shm.c。
 *   2026-12-03 订阅改为每订阅独立绑定，发布热路径移除 flock。
 *   2026-12-22 v10~v12 no-slot 架构、连接位图、独立 doorbell 等待字。
 *   2026-12-25 v13 4 槽 SeqLock 池 + ctrl 单原子字 + memcpy 快拷贝 +
 *              默认 direct 门铃直唤（保留 daemon 合并通知模式可选）。
 *   2026-12-28 按新版 doc/coding-standards.md 补齐对外函数注释、释放置空与显式返回值检查。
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
/* 选槽 CAS 争用重试上限；超过后返回 PLX_ERR_BUSY，不阻塞其他写者。 */
#define PLX_SHM_CLAIM_RETRIES 64u
/* 读者重试上限；防止极端并发下自旋无界。 */
#define PLX_SHM_READ_RETRIES 8u

#if defined(__x86_64__) || defined(__i386__)
#define PLX_CPU_PAUSE() __asm__ volatile("pause" ::: "memory")
#elif defined(__aarch64__) || defined(__arm__)
#define PLX_CPU_PAUSE() __asm__ volatile("yield" ::: "memory")
#else
#define PLX_CPU_PAUSE() ((void)0)
#endif

/*
 * 测试停顿钩子：仅在定义 PLX_TEST_HOOKS 时启用，用于确定性地构造
 * “占槽后暂停 / 槽位变偶后暂停 / 切换 active_idx 后暂停 / 阻塞前暂停”时序。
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
    uint64_t cursor; /* 进程本地读游标：已消费到的 pub_seq */
};

typedef struct plx_shm_state_s {
    int arena_fd;
    int control_fd;
    uint32_t connection_id;      /* daemon 分配的控制连接 ID (0..255) */
    bool connection_known;       /* 是否已从控制响应取得连接 ID */
    bool invalid;                /* 控制面失败后上下文失效，必须重新 plx_open */
    bool waitv_supported;        /* futex_waitv 可用性持久缓存 */
    plx_shm_topic_t *last_topic; /* 1-entry topic 查找缓存 */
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

    /* 返回的旧位图仅用于诊断，置位本身即完成等待登记。 */
    (void)atomic_fetch_or_explicit(
        &ring->waiter_bitmap[state->connection_id / 64u], mask,
        memory_order_acq_rel);
}

/* 撤销本连接在该 topic 上的等待位；每个去重 ring 独立清位，不清 armed。 */
static void plx_shm_waiter_leave(plx_shm_state_t *state, plx_shm_ring_t *ring)
{
    uint64_t mask = UINT64_C(1) << (state->connection_id % 64u);

    /* 返回的旧位图仅用于诊断，清位本身即撤销等待登记。 */
    (void)atomic_fetch_and_explicit(
        &ring->waiter_bitmap[state->connection_id / 64u], ~mask,
        memory_order_acq_rel);
}

/* 控制面失败后上下文失效：已有映射不得再使用旧连接 ID 写位图或占槽。 */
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

/* 校验 daemon 返回的 ring 布局、固定 4 槽容量、通知模式和原子能力。 */
static int plx_shm_validate(const plx_shm_ring_t *ring, uint64_t region_size,
                            uint64_t capacity, const char *topic)
{
    uint64_t topic_hash = 0u;
    const void *nul = NULL;
    int cmp = 0;
    uint32_t ring_state = 0u;
    bool atomics_lock_free = false;
    int result = PLX_OK;

    atomics_lock_free = atomic_is_lock_free(&ring->ctrl) &&
                        atomic_is_lock_free(&ring->pub_seq) &&
                        atomic_is_lock_free(&ring->doorbell) &&
                        atomic_is_lock_free(&ring->armed) &&
                        atomic_is_lock_free(&ring->dirty) &&
                        atomic_is_lock_free(&ring->wake_seq) &&
                        atomic_is_lock_free(&ring->notify_count) &&
                        atomic_is_lock_free(&ring->wake_calls) &&
                        atomic_is_lock_free(&ring->waiter_bitmap[0]) &&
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
        ring->mapping_size != region_size ||
        ring->capacity != PLX_SHM_SLOT_COUNT ||
        capacity != PLX_SHM_SLOT_COUNT) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    if (ring->notify_mode != PLX_SHM_NOTIFY_DIRECT &&
        ring->notify_mode != PLX_SHM_NOTIFY_DAEMON) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    /* topic 标识必须匹配，且 ring 已由 daemon 发布为就绪。 */
    topic_hash = plx_internal_topic_hash(topic);
    nul = memchr(ring->topic, '\0', sizeof(ring->topic));
    if (nul != NULL) {
        cmp = strcmp(ring->topic, topic);
    }
    ring_state = atomic_load_explicit(&ring->state, memory_order_acquire);
    if (ring->topic_hash != topic_hash || nul == NULL || cmp != 0 ||
        ring_state != PLX_SHM_RING_READY) {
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

/* 在已初始化 topic 链表中查找精确字符串，优先命中 1-entry 缓存。 */
static plx_shm_topic_t *plx_shm_find_topic(plx_shm_state_t *state,
                                           const char *topic)
{
    plx_shm_topic_t *entry = NULL;
    int cmp = 0;

    if (state->last_topic != NULL &&
        strcmp(state->last_topic->topic, topic) == 0) {
        entry = state->last_topic;
        goto out;
    }
    entry = state->topics;
    while (entry != NULL) {
        cmp = strcmp(entry->topic, topic);
        if (cmp == 0) {
            state->last_topic = entry;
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
    memset(&address, 0, sizeof(address));
    memset(&timeout, 0, sizeof(timeout));
    memset(path, 0, sizeof(path));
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
    memcpy(address.sun_path, path, strlen(path) + 1u);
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
    /* 连接 ID 随连接失效：旧映射不得再使用旧 ID 写等待位图或槽 owner。 */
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

    memset(&request, 0, sizeof(request));
    memset(response, 0, sizeof(*response));
    request.magic = PLX_SHM_PROTOCOL_MAGIC;
    request.version = PLX_SHM_PROTOCOL_VERSION;
    request.request_size = sizeof(request);
    request.operation = PLXD_OP_INIT_TOPIC;
    request.max_size = max_size;
    memcpy(request.topic, topic, strlen(topic) + 1u);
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
    size_t min_region = sizeof(plx_shm_ring_t) +
                        ((size_t)PLX_SHM_SLOT_COUNT * sizeof(plx_shm_slot_t));
    off_t mapping_offset = 0;
    int rv = 0;
    int result = PLX_OK;

    memset(&response, 0, sizeof(response));
    memset(&info, 0, sizeof(info));
    memset(arena_name, 0, sizeof(arena_name));
    result = plx_shm_request_topic(state, topic, max_size, &response);
    if (result != PLX_OK) {
        goto out;
    }
    result = plx_shm_page_size(&page_size);
    if (result != PLX_OK) {
        goto out;
    }
    if (response.region_size < max_size ||
        response.region_size < min_region ||
        response.region_size % page_size != 0u ||
        response.offset % page_size != 0u ||
        response.offset > (uint64_t)INT64_MAX ||
        response.capacity != PLX_SHM_SLOT_COUNT) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    mapping_offset = (off_t)response.offset;
    if (mapping_offset < 0 || (uint64_t)mapping_offset != response.offset) {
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
    if (rv < 0 || info.st_size < 0 ||
        response.offset > UINT64_MAX - response.region_size ||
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
    memcpy(entry->topic, topic, strlen(topic) + 1u);
    entry->requested_size = max_size;
    entry->offset = response.offset;
    entry->region_size = response.region_size;
    entry->capacity = response.capacity;
    entry->generation = atomic_load_explicit(&ring->generation,
                                             memory_order_acquire);
    entry->ring = ring;
    entry->next = state->topics;
    state->topics = entry;
    state->last_topic = entry;
    goto out;

map_fail:
    rv = munmap(ring, mapping_size);
    (void)rv; /* 映射失败路径不覆盖首个错误。 */
out:
    return result;
}

/* 把 payload 写入指定槽；默认用 memcpy，严格模式下走 64 位原子字。 */
static void plx_shm_copy_to_slot(plx_shm_slot_t *slot, const void *data, size_t len)
{
#ifdef PLX_STRICT_ATOMIC_COPY
    uint64_t word = 0u;
    size_t words = 0u;
    size_t index = 0u;
    size_t chunk = 0u;

    words = (len + sizeof(uint64_t) - 1u) / sizeof(uint64_t);
    for (index = 0u; index < words; index++) {
        word = 0u;
        chunk = len - index * sizeof(uint64_t);
        if (chunk > sizeof(uint64_t)) {
            chunk = sizeof(uint64_t);
        }
        memcpy(&word, (const uint8_t *)data + index * sizeof(uint64_t),
                     chunk); /* 返回值仅为目标地址。 */
        atomic_store_explicit(&slot->payload[index], word, memory_order_relaxed);
    }
#else
    if (len > 0u) {
        memcpy((void *)slot->payload, data, len);
    }
#endif
}

/* 从指定槽拷贝 payload 到本地缓冲；默认用 memcpy，严格模式下走 64 位原子字。 */
static void plx_shm_copy_from_slot(uint8_t *dst, const plx_shm_slot_t *slot,
                                   size_t len)
{
#ifdef PLX_STRICT_ATOMIC_COPY
    uint64_t word = 0u;
    size_t words = 0u;
    size_t index = 0u;
    size_t chunk = 0u;

    words = (len + sizeof(uint64_t) - 1u) / sizeof(uint64_t);
    for (index = 0u; index < words; index++) {
        word = atomic_load_explicit(&slot->payload[index], memory_order_relaxed);
        chunk = len - index * sizeof(uint64_t);
        if (chunk > sizeof(uint64_t)) {
            chunk = sizeof(uint64_t);
        }
        memcpy(dst + index * sizeof(uint64_t), &word, chunk);
    }
#else
    if (len > 0u) {
        memcpy(dst, (const void *)slot->payload, len);
    }
#endif
}

/*
 * 功能：通过 ctrl 单原子字独占一个非 active 空闲槽。
 * 备注：slot_owner[i] 存 connection_id + 1u，0 表示空闲。
 */
static bool plx_shm_acquire_slot(plx_shm_ring_t *ring, uint32_t owner_token,
                                 uint32_t *slot_idx_out)
{
    uint64_t ctrl = 0u;
    uint64_t next_ctrl = 0u;
    uint32_t active = 0u;
    uint32_t start = 0u;
    uint32_t step = 0u;
    uint32_t idx = 0u;
    uint32_t retry = 0u;
    bool acquired = false;
    bool swapped = false;

    ctrl = atomic_load_explicit(&ring->ctrl, memory_order_acquire);
    for (retry = 0u; retry < PLX_SHM_CLAIM_RETRIES; retry++) {
        active = PLX_TB_ACTIVE(ctrl);
        start = (owner_token + retry) % (PLX_SHM_SLOT_COUNT - 1u);
        for (step = 0u; step < (PLX_SHM_SLOT_COUNT - 1u); step++) {
            idx = (active + 1u + ((start + step) % (PLX_SHM_SLOT_COUNT - 1u))) %
                  PLX_SHM_SLOT_COUNT;
            if (PLX_TB_OWNER(ctrl, idx) != 0u) {
                continue;
            }
            next_ctrl = PLX_TB_BUMP_GEN(PLX_TB_SET_OWNER(ctrl, idx, owner_token));
            swapped = atomic_compare_exchange_weak_explicit(&ring->ctrl, &ctrl, next_ctrl,
                    memory_order_acq_rel, memory_order_acquire);
            if (swapped) {
                *slot_idx_out = idx;
                acquired = true;
                goto out;
            }
            /* ctrl 已变化，立刻按最新值重试，避免用过期 active/owner。 */
            break;
        }
        if (step == (PLX_SHM_SLOT_COUNT - 1u)) {
            /* 3 个非 active 槽全被其他写者独占，直接有界失败返回 BUSY。 */
            goto out;
        }
        if (retry >= 4u) {
            PLX_CPU_PAUSE();
        }
    }

out:
    return acquired;
}

/*
 * 功能：通过 ctrl 单原子字释放槽归属，并在版本更新时切换 active_idx。
 * 备注：即使本写者版本落后于当前 active，也必须释放 owner，绝不回退 active_idx。
 */
static bool plx_shm_publish_slot(plx_shm_ring_t *ring, uint32_t slot_idx,
                                 uint32_t owner_token, uint64_t my_version)
{
    plx_shm_slot_t *slots = (plx_shm_slot_t *)(ring + 1);
    uint64_t ctrl = 0u;
    uint64_t next_ctrl = 0u;
    uint32_t active = 0u;
    uint64_t active_ver = 0u;
    bool became_active = false;
    bool swapped = false;

    ctrl = atomic_load_explicit(&ring->ctrl, memory_order_acquire);
    for (;;) {
        active = PLX_TB_ACTIVE(ctrl);
        active_ver = atomic_load_explicit(&slots[active].version,
                                          memory_order_acquire);
        next_ctrl = PLX_TB_SET_OWNER(ctrl, slot_idx, 0u);
        became_active = false;
        if (PLX_TB_OWNER(ctrl, slot_idx) != owner_token) {
            /* 已被异常回收逻辑接管，不再改动 ctrl。 */
            goto out;
        }
        if (my_version > active_ver) {
            next_ctrl = PLX_TB_SET_ACTIVE(next_ctrl, slot_idx);
            became_active = true;
        }
        next_ctrl = PLX_TB_BUMP_GEN(next_ctrl);
        swapped = atomic_compare_exchange_weak_explicit(&ring->ctrl, &ctrl, next_ctrl,
                memory_order_acq_rel, memory_order_acquire);
        if (swapped) {
            goto out;
        }
    }

out:
    return became_active;
}

/* 发布后门铃通知：direct 模式直唤，daemon 模式仅置 dirty 交由后台合并唤醒。 */
static void plx_shm_notify_after_publish(plx_shm_ring_t *ring)
{
    long rv = 0;

    if (ring->notify_mode == PLX_SHM_NOTIFY_DAEMON) {
        /* 仅递增门铃计数供等待方检测新消息，无需旧值。 */
        (void)atomic_fetch_add_explicit(&ring->doorbell, 1u, memory_order_release);
        atomic_store_explicit(&ring->dirty, 1u, memory_order_release);
        goto out;
    }
    /*
     * direct 模式握手（与读者入睡路径严格 seq_cst 全序配对）：
     *   写者：fetch_add(doorbell, seq_cst) -> 读 armed(seq_cst) -> 若为 1 则 exchange(0) 并 FUTEX_WAKE
     *   读者：waiter_enter -> store(armed, 1, seq_cst) -> 读 doorbell(seq_cst) -> 二次扫描 -> futex
     * 即使某次唤醒发生时读者正在入睡途中，读者退出等待也不清 armed，不会吞掉并发唤醒。
     */
    /* 门铃递增只需顺序一致性副作用，无需旧值。 */
    (void)atomic_fetch_add_explicit(&ring->doorbell, 1u, memory_order_seq_cst);
    if (atomic_load_explicit(&ring->armed, memory_order_seq_cst) != 0u) {
        if (atomic_exchange_explicit(&ring->armed, 0u, memory_order_acq_rel) != 0u) {
            /* 统计计数仅作累加，不使用旧值。 */
            (void)atomic_fetch_add_explicit(&ring->notify_count, 1u,
                                            memory_order_relaxed);
            /* 统计计数仅作累加，不使用旧值。 */
            (void)atomic_fetch_add_explicit(&ring->wake_calls, 1u,
                                            memory_order_relaxed);
            rv = syscall(SYS_futex, (uint32_t *)(void *)&ring->doorbell,
                         FUTEX_WAKE, INT_MAX, NULL, NULL, 0);
            (void)rv; /* 竞态下无等待者时返回 0，不作为错误。 */
        }
    }

out:
    return;
}

/* 从订阅对应的 active 槽执行无锁 SeqLock 读取，复制到本地后同步回调。 */
static int plx_shm_receive(plx_subscription_t *subscription, bool *received)
{
    plx_backend_sub_t *binding = subscription->backend;
    plx_shm_ring_t *ring = NULL;
    plx_shm_slot_t *slots = NULL;
    plx_shm_slot_t *slot = NULL;
    plx_msg_t message;
    uint8_t payload_copy[PLX_MAX_PAYLOAD];
    uint64_t ctrl = 0u;
    uint64_t seq1 = 0u;
    uint64_t seq2 = 0u;
    uint64_t ver = 0u;
    uint64_t pub = 0u;
    uint32_t active = 0u;
    uint32_t payload_len = 0u;
    uint32_t retry = 0u;
    bool got = false;
    bool ready = false;
    int result = PLX_OK;

    *received = false;
    memset(&message, 0, sizeof(message));
    if (binding == NULL || binding->topic == NULL) {
        result = PLX_ERR_NOTFOUND;
        goto out;
    }
    ready = plx_shm_topic_ready(binding->topic);
    if (!ready) {
        result = PLX_ERR_NOTFOUND;
        goto out;
    }
    ring = binding->topic->ring;
    slots = (plx_shm_slot_t *)(ring + 1);
    pub = atomic_load_explicit(&ring->pub_seq, memory_order_acquire);
    if (pub <= binding->cursor) {
        goto out;
    }
    for (retry = 0u; retry < PLX_SHM_READ_RETRIES; retry++) {
        ctrl = atomic_load_explicit(&ring->ctrl, memory_order_acquire);
        active = PLX_TB_ACTIVE(ctrl);
        slot = &slots[active];
        seq1 = atomic_load_explicit(&slot->seq, memory_order_acquire);
        if ((seq1 & 1u) != 0u) {
            PLX_CPU_PAUSE();
            continue;
        }
        ver = atomic_load_explicit(&slot->version, memory_order_acquire);
        if (ver <= binding->cursor) {
            /* active 尚未切换完成（写者停在槽提交与 active 切换之间）。 */
            goto out;
        }
        payload_len = atomic_load_explicit(&slot->payload_len, memory_order_acquire);
        if (payload_len > PLX_MAX_PAYLOAD) {
            result = PLX_ERR_PROTO;
            goto out;
        }
        plx_shm_copy_from_slot(payload_copy, slot, payload_len);
        atomic_thread_fence(memory_order_acquire);
        seq2 = atomic_load_explicit(&slot->seq, memory_order_acquire);
        if (seq1 == seq2) {
            got = true;
            break;
        }
        PLX_CPU_PAUSE();
    }
    if (!got) {
        goto out;
    }
    binding->cursor = ver;
    message.topic = subscription->topic;
    message.data = payload_copy;
    message.len = payload_len;
    subscription->callback(&message, subscription->user_data);
    *received = true;

out:
    return result;
}

/*
 * 功能：轮转扫描上下文内全部订阅，把最新值同步交给回调。
 * 备注：每轮从 poll_start 继续，避免前序订阅持续有数据时后排订阅饥饿。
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

/* 计算距离截止点的剩余时间；已超时则置 expired=true。 */
static int plx_shm_remaining(const struct timespec *deadline,
                             struct timespec *remaining, bool *expired)
{
    struct timespec now;
    int rv = 0;
    int result = PLX_OK;

    memset(&now, 0, sizeof(now));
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
 * 功能：初始化共享内存后端的私有状态与空 topic 缓存。
 * 入参 plx：待初始化的上下文，不得为空。
 * 返回值：PLX_OK 表示成功；PLX_ERR_NOMEM 表示分配失败。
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
    state->waitv_supported = true;
    plx->backend_state = state;

out:
    return result;
}

/*
 * 功能：释放所有 topic 映射、控制连接、全局 arena fd 及后端状态。
 * 入参 plx：上下文，内部允许 backend_state 为空。
 * 返回值：无。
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
        entry = NULL;
        entry = next;
    }
    state->topics = NULL;
    state->last_topic = NULL;
    plx_shm_control_close(state);
    if (state->arena_fd >= 0) {
        rv = close(state->arena_fd);
        (void)rv; /* close 无错误返回通道。 */
        state->arena_fd = -1;
    }
    free(state);
    state = NULL;
    plx->backend_state = NULL;

out:
    return;
}

/*
 * 功能：检查共享内存后端私有状态是否已就绪。
 * 入参 plx：上下文，不得为空。
 * 返回值：PLX_OK 表示正常；PLX_ERR_IO 表示后端状态缺失。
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
 * 入参 plx：上下文，不得为空。
 * 入参 topic：已校验的 topic 字符串。
 * 入参 max_size：topic 区域总字节上限。
 * 返回值：PLX_OK 表示成功；其余为 PLX_ERR_* 错误码。
 */
int plx_backend_topic_init(plx_ctx_t *plx, const char *topic, size_t max_size)
{
    plx_shm_state_t *state = plx->backend_state;
    plx_shm_topic_t *entry = NULL;
    bool ready = false;
    int result = PLX_OK;

    if (state == NULL || state->invalid) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    entry = plx_shm_find_topic(state, topic);
    if (entry != NULL) {
        ready = plx_shm_topic_ready(entry);
        if (entry->requested_size != max_size) {
            result = PLX_ERR_INVAL;
        } else if (!ready) {
            result = PLX_ERR_NOTFOUND;
        }
        goto out;
    }
    result = plx_shm_map_topic(plx, topic, max_size);

out:
    return result;
}

/*
 * 功能：向 daemon 分配的 4 槽 SeqLock ring 发布最新样本。
 * 入参 plx：上下文，不得为空。
 * 入参 topic：已初始化的 topic 字符串。
 * 入参 data：payload 地址，len 为 0 时允许为空。
 * 入参 len：payload 字节长度，不超过 PLX_MAX_PAYLOAD。
 * 返回值：PLX_OK 表示成功；PLX_ERR_BUSY 表示槽位忙；其余为 PLX_ERR_* 错误码。
 */
int plx_backend_pub(plx_ctx_t *plx, const char *topic, const void *data,
                    size_t len)
{
    plx_shm_state_t *state = plx->backend_state;
    plx_shm_topic_t *entry = NULL;
    plx_shm_ring_t *ring = NULL;
    plx_shm_slot_t *slots = NULL;
    plx_shm_slot_t *slot = NULL;
    uint32_t owner_token = 0u;
    uint32_t slot_idx = 0u;
    uint64_t seq = 0u;
    uint64_t my_version = 0u;
    bool ready = false;
    bool state_ok = false;
    bool acquired = false;
    int result = PLX_OK;

    entry = plx_shm_find_topic(state, topic);
    ready = plx_shm_topic_ready(entry);
    if (!ready) {
        result = PLX_ERR_NOTFOUND;
        goto out;
    }
    if (len > PLX_MAX_PAYLOAD || (len > 0u && data == NULL)) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    state_ok = plx_shm_state_ok(state);
    if (!state_ok || !state->connection_known) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    ring = entry->ring;
    slots = (plx_shm_slot_t *)(ring + 1);
    owner_token = state->connection_id + 1u;

    /* Step 1: 独占一个非 active 的空闲槽（最多 3 个候选）。 */
    acquired = plx_shm_acquire_slot(ring, owner_token, &slot_idx);
    if (!acquired) {
        result = PLX_ERR_BUSY;
        goto out;
    }
    PLX_TEST_HOOK(PLX_TEST_STAGE_RESERVED, (uint64_t)slot_idx);
    slot = &slots[slot_idx];

    /* Step 2: 递增 seq 为奇数，写 payload/version/len，再递增 seq 为偶数。 */
    seq = atomic_load_explicit(&slot->seq, memory_order_relaxed);
    if ((seq & 1u) != 0u) {
        /* 异常回收后的奇数 seq 槽：先补成偶数再进入新一轮写入。 */
        seq++;
        atomic_store_explicit(&slot->seq, seq, memory_order_relaxed);
    }
    atomic_store_explicit(&slot->seq, seq + 1u, memory_order_release);
    PLX_TEST_HOOK(PLX_TEST_STAGE_CLAIMED, (uint64_t)slot_idx);
    atomic_thread_fence(memory_order_release);
    my_version = atomic_fetch_add_explicit(&ring->pub_seq, 1u,
                                           memory_order_acq_rel) + 1u;
    plx_shm_copy_to_slot(slot, data, len);
    atomic_store_explicit(&slot->version, my_version, memory_order_relaxed);
    atomic_store_explicit(&slot->payload_len, (uint32_t)len, memory_order_relaxed);
    atomic_store_explicit(&slot->seq, seq + 2u, memory_order_release);
    PLX_TEST_HOOK(PLX_TEST_STAGE_SLOT_COMMITTED, my_version);

    /* Step 3: 释放本槽归属，若本样本最新则切换 active_idx。 */
    /* 并发下即使本样本已被更新样本超越，发布本身仍算成功。 */
    (void)plx_shm_publish_slot(ring, slot_idx, owner_token, my_version);
    PLX_TEST_HOOK(PLX_TEST_STAGE_COMMITTED, my_version);

    /* Step 4: 按通知模式计数并触发门铃唤醒。 */
    /* wake_seq 仅供读者判断是否有新发布与统计，无需旧值。 */
    (void)atomic_fetch_add_explicit(&ring->wake_seq, 1u, memory_order_release);
    plx_shm_notify_after_publish(ring);

out:
    return result;
}

/*
 * 功能：为订阅绑定 topic 并初始化进程本地读游标。
 * 入参 plx：上下文，不得为空。
 * 入参 subscription：公共订阅节点，不得为空。
 * 返回值：PLX_OK 表示成功；其余为 PLX_ERR_* 错误码。
 */
int plx_backend_subscribe(plx_ctx_t *plx, plx_subscription_t *subscription)
{
    plx_shm_state_t *state = plx->backend_state;
    plx_shm_topic_t *topic_entry = NULL;
    plx_backend_sub_t *binding = NULL;
    plx_shm_ring_t *ring = NULL;
    bool ready = false;
    bool state_ok = false;
    int result = PLX_OK;

    if (state == NULL || subscription == NULL) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    topic_entry = plx_shm_find_topic(state, subscription->topic);
    ready = plx_shm_topic_ready(topic_entry);
    if (!ready) {
        result = PLX_ERR_NOTFOUND;
        goto out;
    }
    state_ok = plx_shm_state_ok(state);
    if (!state_ok || !state->connection_known) {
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
    /* 新订阅与重订都从当前 pub_seq 起步，不接收历史消息。 */
    binding->cursor = atomic_load_explicit(&ring->pub_seq, memory_order_acquire);
    subscription->backend = binding;
    binding = NULL;

out:
    free(binding);
    binding = NULL;
    return result;
}

/*
 * 功能：释放订阅的本地绑定，保留 daemon 分配的 topic 区域供后续使用。
 * 入参 plx：上下文，不得为空。
 * 入参 subscription：待退订的公共订阅节点，不得为空。
 * 返回值：PLX_OK 表示成功；PLX_ERR_INVAL/PLX_ERR_NOTFOUND 表示状态异常。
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
 * 入参 plx：上下文，不得为空。
 * 入参 topic：已初始化的 topic 字符串。
 * 出参 stats：输出统计结构，size 必须等于 sizeof(plx_topic_stats_t)。
 * 返回值：PLX_OK 表示成功；其余为 PLX_ERR_* 错误码。
 */
int plx_backend_topic_stats(plx_ctx_t *plx, const char *topic,
                            plx_topic_stats_t *stats)
{
    plx_shm_state_t *state = NULL;
    plx_shm_topic_t *entry = NULL;
    plx_shm_ring_t *ring = NULL;
    bool state_ok = false;
    bool ready = false;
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
    state_ok = plx_shm_state_ok(state);
    if (!state_ok) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    entry = plx_shm_find_topic(state, topic);
    ready = plx_shm_topic_ready(entry);
    if (!ready) {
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
 * 功能：等待门铃 futex 或读取共享 ring，并在调用线程同步执行回调。
 * 入参 plx：上下文，不得为空。
 * 入参 timeout_ms：正数超时毫秒，0 非阻塞，-1 持续等待。
 * 返回值：处理至少一条返回 1，超时 0，协议或系统错误为负数。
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
    bool duplicate = false;
    bool expired = false;
    bool waiting = false;
    bool guarded = false;
    int guard_expected = 0;
    long rv = 0;
    bool state_ok = false;
    bool guard_acquired = false;
    int result = PLX_OK;

    if (state == NULL || plx->subscriptions == NULL) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    state_ok = plx_shm_state_ok(state);
    if (!state_ok) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    /* 重入与并发 poll 一律拒绝：回调游标与等待位图都不做并发保护。 */
    guard_acquired = atomic_compare_exchange_strong_explicit(&plx->poll_guard,
            &guard_expected, 1, memory_order_acq_rel, memory_order_acquire);
    if (!guard_acquired) {
        result = PLX_ERR_BUSY;
        goto out;
    }
    guarded = true;
    memset(&deadline, 0, sizeof(deadline));
    memset(&remaining, 0, sizeof(remaining));
    memset(&slice, 0, sizeof(slice));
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
            result = 0;
            goto out;
        }
        for (ring_index = 0u; ring_index < wait_count; ring_index++) {
            plx_shm_waiter_enter(state, wait_rings[ring_index]);
            atomic_store_explicit(&wait_rings[ring_index]->armed, 1u,
                                  memory_order_seq_cst);
        }
        waiting = true;
        for (ring_index = 0u; ring_index < wait_count; ring_index++) {
            wait_values[ring_index] = atomic_load_explicit(
                &wait_rings[ring_index]->doorbell, memory_order_seq_cst);
        }
        result = plx_shm_scan(plx, &handled);
        if (result != PLX_OK) {
            goto out;
        }
        if (handled > 0u) {
            result = 1;
            goto out;
        }
        wait_timeout = NULL;
        if (timeout_ms > 0) {
            expired = false;
            result = plx_shm_remaining(&deadline, &remaining, &expired);
            if (result != PLX_OK) {
                goto out;
            }
            if (expired) {
                result = 0;
                goto out;
            }
            wait_timeout = &remaining;
        }
        PLX_TEST_HOOK(PLX_TEST_STAGE_PRE_WAIT, 0u);
        if (wait_count == 1u) {
            rv = syscall(SYS_futex,
                         (uint32_t *)(void *)&wait_rings[0]->doorbell,
                         FUTEX_WAIT, wait_values[0], wait_timeout, NULL, 0);
        } else if (state->waitv_supported) {
            for (ring_index = 0u; ring_index < wait_count; ring_index++) {
                waitv[ring_index].val = wait_values[ring_index];
                waitv[ring_index].uaddr = (uint64_t)(uintptr_t)
                    (uint32_t *)(void *)&wait_rings[ring_index]->doorbell;
                waitv[ring_index].flags = FUTEX_32;
                waitv[ring_index].__reserved = 0u;
            }
            /* futex_waitv 的 timeout 是绝对截止时间，第 5 个系统调用参数是 clockid。 */
            rv = syscall(SYS_futex_waitv, waitv, (unsigned int)wait_count,
                         0u, timeout_ms > 0 ? &deadline : NULL,
                         CLOCK_MONOTONIC);
            if (rv < 0 && (errno == ENOSYS || errno == EINVAL)) {
                /* 旧内核或非 32 位 futex 场景，持久退化为首 ring 短超时等待。 */
                state->waitv_supported = false;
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
                    result = 0;
                    goto out;
                }
            }
            continue;
        }
        result = PLX_ERR_IO;
        goto out;
    }

out:
    /* 任何退出路径都必须撤销等待位图，不清 armed 以防并发唤醒丢失。 */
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
