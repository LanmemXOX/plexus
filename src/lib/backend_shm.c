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
#define PLX_SHM_LOCK_SHARDS 256u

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
    size_t subscriber_index;
};

typedef struct plx_shm_state_s {
    int arena_fd;
    int control_fd;
    plx_shm_topic_t *topics;
} plx_shm_state_t;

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

/* 按 topic 哈希选择 arena 文件的字节范围锁，降低全局注册锁竞争。 */
static int plx_shm_lock_topic(int fd, uint64_t topic_hash, bool lock)
{
    struct flock range;
    int command = lock ? F_SETLKW : F_SETLK;
    int rv = 0;
    int result = PLX_OK;

    (void)memset(&range, 0, sizeof(range)); /* 返回值仅为目标地址。 */
    range.l_type = lock ? F_WRLCK : F_UNLCK;
    range.l_whence = SEEK_SET;
    range.l_start = (off_t)(1u + (topic_hash % PLX_SHM_LOCK_SHARDS));
    range.l_len = 1;
    do {
        rv = fcntl(fd, command, &range);
    } while (rv < 0 && errno == EINTR);
    if (rv < 0) {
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

    atomics_lock_free = atomic_is_lock_free(&ring->write_pos) &&
                        atomic_is_lock_free(&ring->wake_seq) &&
                        atomic_is_lock_free(&ring->waiter_count) &&
                        atomic_is_lock_free(&ring->dirty) &&
                        atomic_is_lock_free(&ring->notify_count) &&
                        atomic_is_lock_free(&ring->wake_calls) &&
                        atomic_is_lock_free(&ring->generation) &&
                        atomic_is_lock_free(&ring->active_subscribers) &&
                        atomic_is_lock_free(&ring->subscribers[0].state) &&
                        atomic_is_lock_free(&ring->subscribers[0].wake_sequence) &&
                        atomic_is_lock_free(&ring->subscribers[0].waiting) &&
                        atomic_is_lock_free(&ring->subscribers[0].read_pos);
    if (!atomics_lock_free) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    /* 头部字段必须与本进程编译期的协议版本一致。 */
    if (ring->magic != PLX_SHM_PROTOCOL_MAGIC ||
        ring->version != PLX_SHM_PROTOCOL_VERSION ||
        ring->header_size != sizeof(*ring) ||
        ring->max_subscribers != PLX_SHM_MAX_SUBSCRIBERS ||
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
        response->response_size != sizeof(*response) || response->status > 0) {
        result = PLX_ERR_PROTO;
        goto close_fail;
    }
    result = response->status;
    goto out;

close_fail:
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

/* 订阅者在进入 topic 级 futex 等待前登记，供 daemon 判断是否值得唤醒。 */
static void plx_shm_waiter_enter(plx_shm_ring_t *ring)
{
    (void)atomic_fetch_add_explicit(&ring->waiter_count, 1u,
                                    memory_order_acq_rel);
}

/* 订阅者退出等待后撤销登记。 */
static void plx_shm_waiter_leave(plx_shm_ring_t *ring)
{
    (void)atomic_fetch_sub_explicit(&ring->waiter_count, 1u,
                                    memory_order_acq_rel);
}

/* 预留一个单调写位置，不依赖订阅者游标。 */
/*
 * 功能：为最新值写入预留一个单调位置。
 * 入参 ring：目标 topic ring。
 * 出参 position：返回预留的逻辑位置。
 * 返回值：恒为 PLX_OK。
 * 备注：发布路径不再依赖订阅者游标，也不做容量背压；槽位按 ring 容量覆盖。
 */
static int plx_shm_reserve(plx_shm_ring_t *ring, uint64_t *position)
{
    *position = atomic_fetch_add_explicit(&ring->write_pos, 1u,
                                          memory_order_acq_rel);
    return PLX_OK;
}

/* 从订阅对应的 ring 读取当前最新 payload，复制到本地后同步回调。 */
static int plx_shm_receive(plx_subscription_t *subscription, bool *received)
{
    plx_backend_sub_t *binding = subscription->backend;
    plx_shm_ring_t *ring = binding->topic->ring;
    plx_shm_subscriber_t *subscriber = &ring->subscribers[binding->subscriber_index];
    plx_shm_slot_t *slots = (plx_shm_slot_t *)(ring + 1);
    plx_shm_slot_t *slot = NULL;
    plx_msg_t message;
    uint8_t payload_copy[PLX_MAX_PAYLOAD];
    uint64_t position = 0;
    uint64_t tail = 0;
    uint64_t target = 0;
    uint64_t sequence = 0;
    uint64_t sequence_after = 0;
    uint32_t payload_len = 0u;
    int result = PLX_OK;

    *received = false;
    (void)memset(&message, 0, sizeof(message)); /* 返回值仅为目标地址。 */
    if (!plx_shm_topic_ready(binding->topic)) {
        result = PLX_ERR_NOTFOUND;
        goto out;
    }
    position = atomic_load_explicit(&subscriber->read_pos, memory_order_relaxed);
    tail = atomic_load_explicit(&ring->write_pos, memory_order_acquire);
    if (position >= tail) {
        goto out;
    }
    target = tail - 1u;
    slot = &slots[target % ring->capacity];
    sequence = atomic_load_explicit(&slot->sequence, memory_order_acquire);
    if (sequence != target + 1u) {
        goto out;
    }
    payload_len = slot->payload_len;
    if (payload_len > PLX_MAX_PAYLOAD) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    if (payload_len > 0u) {
        (void)memcpy(payload_copy, slot->payload, payload_len); /* 返回值仅为目标地址。 */
    }
    atomic_thread_fence(memory_order_acquire);
    sequence_after = atomic_load_explicit(&slot->sequence, memory_order_acquire);
    if (sequence_after != sequence) {
        /* 读取期间槽位被覆盖或进入写入中状态，丢弃本次读取。 */
        goto out;
    }
    message.topic = subscription->topic;
    message.data = payload_copy;
    message.len = payload_len;
    subscription->callback(&message, subscription->user_data);
    atomic_store_explicit(&subscriber->read_pos, tail, memory_order_release);
    *received = true;
    result = PLX_OK;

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
    plx_shm_slot_t *slots = NULL;
    plx_shm_slot_t *slot = NULL;
    uint64_t position = 0u;
    int result = PLX_OK;

    entry = plx_shm_find_topic(state, topic);
    if (!plx_shm_topic_ready(entry)) {
        result = PLX_ERR_NOTFOUND;
        goto out;
    }
    ring = entry->ring;
    result = plx_shm_reserve(ring, &position);
    if (result != PLX_OK) {
        goto out;
    }
    slots = (plx_shm_slot_t *)(ring + 1);
    slot = &slots[position % ring->capacity];
    atomic_store_explicit(&slot->sequence,
                          (position + 1u) | PLX_SHM_SLOT_WRITING,
                          memory_order_release);
    if (len > 0u) {
        (void)memcpy(slot->payload, data, len); /* 返回值仅为目标地址。 */
    }
    slot->payload_len = (uint32_t)len;
    atomic_store_explicit(&slot->sequence, position + 1u, memory_order_release);
    /* 门铃单调递增，避免多写者按完成顺序回退；daemon 只在本 topic dirty 时唤醒。 */
    (void)atomic_fetch_add_explicit(&ring->wake_seq, 1u, memory_order_release);
    atomic_store_explicit(&ring->dirty, 1u, memory_order_release);

out:
    return result;
}

/*
 * 功能：在已初始化的 daemon topic 区域登记一个固定订阅槽。
 * 入参 plx：公共层已写入 topic 与回调的上下文。
 * 返回值：成功 PLX_OK，未初始化 NOTFOUND，槽满 PLX_ERR_BUSY，其他失败为负数。
 * 备注：新订阅从当前 write_pos 开始，不接收历史消息。
 */
int plx_backend_subscribe(plx_ctx_t *plx, plx_subscription_t *subscription)
{
    plx_shm_state_t *state = plx->backend_state;
    plx_shm_topic_t *topic_entry = NULL;
    plx_backend_sub_t *binding = NULL;
    plx_shm_ring_t *ring = NULL;
    plx_shm_subscriber_t *subscriber = NULL;
    uint64_t position = 0u;
    uint64_t owner_start = 0u;
    uint32_t expected = PLX_SHM_SUB_FREE;
    size_t index = 0u;
    bool registered = false;
    int rv = 0;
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
    binding = calloc(1u, sizeof(*binding));
    if (binding == NULL) {
        result = PLX_ERR_NOMEM;
        goto out;
    }
    binding->topic = topic_entry;
    ring = topic_entry->ring;
    result = plx_shm_lock_topic(state->arena_fd, ring->topic_hash, true);
    if (result != PLX_OK) {
        goto subscribe_fail;
    }
    (void)plx_internal_proc_start_time(getpid(), &owner_start);
    for (index = 0u; index < PLX_SHM_MAX_SUBSCRIBERS; index++) {
        subscriber = &ring->subscribers[index];
        expected = PLX_SHM_SUB_FREE;
        if (atomic_compare_exchange_strong_explicit(&subscriber->state, &expected,
                PLX_SHM_SUB_REGISTERING, memory_order_acquire, memory_order_relaxed)) {
            position = atomic_load_explicit(&ring->write_pos, memory_order_acquire);
            atomic_store_explicit(&subscriber->read_pos, position, memory_order_relaxed);
            atomic_store_explicit(&subscriber->waiting, 0u, memory_order_relaxed);
            atomic_store_explicit(&subscriber->wake_sequence, 0u, memory_order_relaxed);
            subscriber->owner_token = ((uint64_t)(unsigned long)getpid() << 32) |
                                      (owner_start & UINT32_MAX);
            atomic_store_explicit(&subscriber->state, PLX_SHM_SUB_ACTIVE,
                                  memory_order_release);
            binding->subscriber_index = index;
            subscription->backend = binding;
            registered = true;
            break;
        }
    }
    if (!registered) {
        result = PLX_ERR_BUSY;
        goto unlock_fail;
    }
    (void)atomic_fetch_add_explicit(&ring->active_subscribers, 1u,
                                    memory_order_release);
    result = plx_shm_lock_topic(state->arena_fd, ring->topic_hash, false);
    if (result != PLX_OK) {
        goto registered_fail;
    }
    binding = NULL;
    goto out;

registered_fail:
    atomic_store_explicit(&subscriber->state, PLX_SHM_SUB_FREE, memory_order_release);
    (void)atomic_fetch_sub_explicit(&ring->active_subscribers, 1u,
                                    memory_order_acq_rel);
    subscription->backend = NULL;
    goto subscribe_fail;
unlock_fail:
    rv = plx_shm_lock_topic(state->arena_fd, ring->topic_hash, false);
    (void)rv; /* 保留原始注册错误。 */
subscribe_fail:
    free(binding);
    binding = NULL;
out:
    return result;
}

/*
 * 功能：释放固定订阅槽，保留 daemon 分配的 topic 区域供后续使用。
 * 入参 plx：持有有效订阅的上下文。
 * 返回值：成功 PLX_OK，状态或锁操作失败返回负数。
 * 备注：客户端不释放 topic 区域，也不 shm_unlink 全局 arena。
 */
int plx_backend_unsubscribe(plx_ctx_t *plx, plx_subscription_t *subscription)
{
    plx_shm_state_t *state = plx->backend_state;
    plx_backend_sub_t *binding = NULL;
    plx_shm_ring_t *ring = NULL;
    plx_shm_subscriber_t *subscriber = NULL;
    uint32_t previous = 0u;
    int rv = 0;
    int result = PLX_OK;

    if (state == NULL || subscription == NULL) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    binding = subscription->backend;
    if (binding == NULL || binding->topic == NULL ||
        binding->subscriber_index >= PLX_SHM_MAX_SUBSCRIBERS) {
        result = PLX_ERR_NOTFOUND;
        goto out;
    }
    ring = binding->topic->ring;
    if (!plx_shm_topic_ready(binding->topic)) {
        subscription->backend = NULL;
        free(binding);
        binding = NULL;
        result = PLX_ERR_NOTFOUND;
        goto out;
    }
    result = plx_shm_lock_topic(state->arena_fd, ring->topic_hash, true);
    if (result != PLX_OK) {
        goto out;
    }
    subscriber = &ring->subscribers[binding->subscriber_index];
    atomic_store_explicit(&subscriber->read_pos,
        atomic_load_explicit(&ring->write_pos, memory_order_acquire),
        memory_order_release);
    atomic_store_explicit(&subscriber->waiting, 0u, memory_order_release);
    atomic_store_explicit(&subscriber->state, PLX_SHM_SUB_FREE, memory_order_release);
    subscriber->owner_token = 0u;
    previous = atomic_fetch_sub_explicit(&ring->active_subscribers, 1u,
                                         memory_order_acq_rel);
    if (previous == 0u) {
        (void)atomic_fetch_add_explicit(&ring->active_subscribers, 1u,
                                        memory_order_acq_rel);
        result = PLX_ERR_IO;
    }
    rv = plx_shm_lock_topic(state->arena_fd, ring->topic_hash, false);
    (void)rv; /* 槽位已经清理，解锁失败不阻止释放本地绑定。 */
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
    entry = plx_shm_find_topic(state, topic);
    if (!plx_shm_topic_ready(entry)) {
        result = PLX_ERR_NOTFOUND;
        goto out;
    }
    ring = entry->ring;
    stats->waiters = atomic_load_explicit(&ring->waiter_count,
                                          memory_order_acquire);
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
 * 入参 plx：已登记订阅槽的上下文。
 * 入参 timeout_ms：正数有限等待，0 非阻塞，-1 持续等待。
 * 返回值：处理至少一条返回 1，超时 0，协议或系统错误为负数。
 * 备注：每次最多处理 PLX_POLL_BATCH 条，EINTR 使用原截止点重试。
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
    bool received = false;
    bool progress = false;
    bool expired = false;
    bool waiting = false;
    long rv = 0;
    int result = PLX_OK;

    if (state == NULL || plx->subscriptions == NULL) {
        result = PLX_ERR_INVAL;
        goto out;
    }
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
        progress = false;
        for (subscription = plx->subscriptions;
             subscription != NULL && handled < PLX_POLL_BATCH;
             subscription = subscription->next) {
            result = plx_shm_receive(subscription, &received);
            if (result != PLX_OK) {
                goto out;
            }
            if (received) {
                handled++;
                progress = true;
            }
        }
        if (handled > 0u && (!progress || handled >= PLX_POLL_BATCH)) {
            result = 1;
            goto out;
        }
        if (timeout_ms == 0) {
            result = handled > 0u ? 1 : 0;
            goto out;
        }

        /* 收集本次等待涉及的唯一 topic ring，供 waiter_count 和 futex_waitv 使用。 */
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
            plx_shm_waiter_enter(wait_rings[ring_index]);
        }
        waiting = true;
        for (ring_index = 0u; ring_index < wait_count; ring_index++) {
            wait_values[ring_index] = (uint32_t)atomic_load_explicit(
                &wait_rings[ring_index]->wake_seq, memory_order_acquire);
        }
        progress = false;
        for (subscription = plx->subscriptions;
             subscription != NULL && handled < PLX_POLL_BATCH;
             subscription = subscription->next) {
            result = plx_shm_receive(subscription, &received);
            if (result != PLX_OK) {
                goto out;
            }
            if (received) {
                handled++;
                progress = true;
            }
        }
        if (progress) {
            for (ring_index = 0u; ring_index < wait_count; ring_index++) {
                plx_shm_waiter_leave(wait_rings[ring_index]);
            }
            waiting = false;
            continue;
        }
        wait_timeout = NULL;
        if (timeout_ms > 0) {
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
        if (wait_count == 1u) {
            rv = syscall(SYS_futex,
                         (uint32_t *)(void *)&wait_rings[0]->wake_seq,
                         FUTEX_WAIT, wait_values[0], wait_timeout, NULL, 0);
        } else if (waitv_supported) {
            for (ring_index = 0u; ring_index < wait_count; ring_index++) {
                waitv[ring_index].val = wait_values[ring_index];
                waitv[ring_index].uaddr = (uint64_t)(uintptr_t)
                    (uint32_t *)(void *)&wait_rings[ring_index]->wake_seq;
                waitv[ring_index].flags = FUTEX_32;
                waitv[ring_index].__reserved = 0u;
            }
            rv = syscall(SYS_futex_waitv, waitv, (unsigned int)wait_count,
                         0u, wait_timeout, NULL, 0);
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
                         (uint32_t *)(void *)&wait_rings[0]->wake_seq,
                         FUTEX_WAIT, wait_values[0], wait_timeout, NULL, 0);
        }
        for (ring_index = 0u; ring_index < wait_count; ring_index++) {
            plx_shm_waiter_leave(wait_rings[ring_index]);
        }
        waiting = false;
        if (rv == 0 || errno == EAGAIN || errno == EINTR) {
            continue;
        }
        if (errno == ETIMEDOUT) {
            if (timeout_ms > 0) {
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
            plx_shm_waiter_leave(wait_rings[ring_index]);
        }
    }
    return result;
}
