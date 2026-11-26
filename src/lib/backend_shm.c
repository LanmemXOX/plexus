/*
 * 创建日期: 2026-11-11
 * 功能: 由 plexusd 分配全局 arena 的共享内存发布订阅后端（本分支唯一实现）。
 * 历史:
 *   2026-11-12 移除 io_uring 和 AF_UNIX 数据面，改为共享 ring 与 futex。
 *   2026-11-13 改为 daemon 按页分配固定 topic 区域，控制面仅申请空间。
 *   2026-11-24 仅唤醒睡眠订阅者，消息槽直接保存 payload 并隔离热点行。
 *   2026-11-26 裁剪为只保留共享内存后端，删除 epoll 对照实现与编译期选择，
 *              文件由 backend_uring.c 更名为 backend_shm.c。
 */
#define _GNU_SOURCE
#include "internal.h"
#include "shm_protocol.h"

#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/time.h>
#include <sys/types.h>
#include <sys/un.h>
#include <linux/futex.h>
#include <time.h>
#include <unistd.h>

#define PLX_SHM_NAME_SIZE 64u
#define PLX_SHM_RETRIES 4u

typedef struct plx_shm_topic_s plx_shm_topic_t;

struct plx_shm_topic_s {
    char topic[PLX_MAX_TOPIC + 1u];
    uint64_t requested_size;
    uint64_t offset;
    uint64_t region_size;
    uint64_t capacity;
    plx_shm_ring_t *ring;
    plx_shm_topic_t *next;
};

typedef struct plx_shm_state_s {
    int arena_fd;
    plx_shm_topic_t *topics;
    plx_shm_topic_t *subscription;
    size_t subscriber_index;
} plx_shm_state_t;

/* 格式化当前用户的 daemon 控制 socket 路径。 */
static int plx_shm_socket_path(char *path, size_t size)
{
    int written = 0;
    int result = PLX_OK;

    written = snprintf(path, size, PLXD_SOCKET_PATH_FORMAT,
                       (unsigned long)getuid());
    if (written < 0 || (size_t)written >= size) {
        result = PLX_ERR_IO;
    }
    return result;
}

/* 格式化当前用户的全局 arena 名称。 */
static int plx_shm_arena_name(char *name, size_t size)
{
    int written = 0;
    int result = PLX_OK;

    written = snprintf(name, size, PLXD_SHM_NAME_FORMAT,
                       (unsigned long)getuid());
    if (written < 0 || (size_t)written >= size) {
        result = PLX_ERR_IO;
    }
    return result;
}

/* 对 arena 加共享或独占锁，EINTR 时重试。 */
static int plx_shm_lock(int fd, int operation)
{
    int rv = 0;
    int result = PLX_OK;

    do {
        rv = flock(fd, operation);
    } while (rv < 0 && errno == EINTR);
    if (rv < 0) {
        result = PLX_ERR_IO;
    }
    return result;
}

/* 解锁 arena，并显式返回错误。 */
static int plx_shm_unlock(int fd)
{
    int rv = 0;
    int result = PLX_OK;

    do {
        rv = flock(fd, LOCK_UN);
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
                        atomic_is_lock_free(&ring->active_subscribers) &&
                        atomic_is_lock_free(&ring->subscribers[0].state) &&
                        atomic_is_lock_free(&ring->subscribers[0].wake_sequence) &&
                        atomic_is_lock_free(&ring->subscribers[0].waiting) &&
                        atomic_is_lock_free(&ring->subscribers[0].read_pos);
    if (!atomics_lock_free || ring->magic != PLX_SHM_PROTOCOL_MAGIC ||
        ring->version != PLX_SHM_PROTOCOL_VERSION ||
        ring->header_size != sizeof(*ring) ||
        ring->max_subscribers != PLX_SHM_MAX_SUBSCRIBERS ||
        ring->payload_capacity != PLX_SHM_PAYLOAD_CAPACITY ||
        ring->mapping_size != region_size || ring->capacity != capacity ||
        capacity < PLX_SHM_MIN_SLOTS || capacity > UINT32_MAX ||
        ring->topic_hash != plx_internal_topic_hash(topic) ||
        memchr(ring->topic, '\0', sizeof(ring->topic)) == NULL ||
        strcmp(ring->topic, topic) != 0 ||
        atomic_load_explicit(&ring->state, memory_order_acquire) != PLX_SHM_RING_READY) {
        result = PLX_ERR_PROTO;
    }
    return result;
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

/* 通过 SOCK_SEQPACKET 控制面向 daemon 申请固定 topic 区域。 */
static int plx_shm_request_topic(const char *topic, size_t max_size,
                                 plxd_init_response_t *response)
{
    struct sockaddr_un address;
    struct timeval timeout;
    plxd_init_request_t request;
    char path[sizeof(address.sun_path)];
    ssize_t io_size = 0;
    int fd = -1;
    int rv = 0;
    int result = PLX_OK;

    (void)memset(&address, 0, sizeof(address)); /* 返回值仅为目标地址。 */
    (void)memset(&timeout, 0, sizeof(timeout)); /* 返回值仅为目标地址。 */
    (void)memset(&request, 0, sizeof(request)); /* 返回值仅为目标地址。 */
    (void)memset(response, 0, sizeof(*response)); /* 返回值仅为目标地址。 */
    (void)memset(path, 0, sizeof(path)); /* 返回值仅为目标地址。 */
    result = plx_shm_socket_path(path, sizeof(path));
    if (result != PLX_OK) {
        goto out;
    }
    request.magic = PLX_SHM_PROTOCOL_MAGIC;
    request.version = PLX_SHM_PROTOCOL_VERSION;
    request.request_size = sizeof(request);
    request.operation = PLXD_OP_INIT_TOPIC;
    request.max_size = max_size;
    (void)memcpy(request.topic, topic, strlen(topic) + 1u); /* 返回值仅为目标地址。 */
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
    do {
        io_size = send(fd, &request, sizeof(request), MSG_NOSIGNAL);
    } while (io_size < 0 && errno == EINTR);
    if (io_size != (ssize_t)sizeof(request)) {
        result = PLX_ERR_IO;
        goto close_fail;
    }
    do {
        io_size = recv(fd, response, sizeof(*response), MSG_TRUNC);
    } while (io_size < 0 && errno == EINTR);
    if (io_size != (ssize_t)sizeof(*response) ||
        response->magic != PLX_SHM_PROTOCOL_MAGIC ||
        response->version != PLX_SHM_PROTOCOL_VERSION ||
        response->response_size != sizeof(*response) || response->status > 0) {
        result = PLX_ERR_PROTO;
        goto close_fail;
    }
    result = response->status;

close_fail:
    rv = close(fd);
    if (rv < 0 && result == PLX_OK) {
        result = PLX_ERR_IO;
    }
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
    result = plx_shm_request_topic(topic, max_size, &response);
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
        result = plx_shm_arena_name(arena_name, sizeof(arena_name));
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

/* 只对已发布等待状态的订阅者执行 futex 唤醒。 */
static int plx_shm_wake(plx_shm_subscriber_t *subscriber)
{
    long rv = 0;
    int result = PLX_OK;

    if (atomic_load_explicit(&subscriber->waiting, memory_order_acquire) == 0u) {
        goto out;
    }
    (void)atomic_fetch_add_explicit(&subscriber->wake_sequence, 1u,
                                    memory_order_acq_rel);
    rv = syscall(SYS_futex, (uint32_t *)(void *)&subscriber->wake_sequence,
                 FUTEX_WAKE, INT_MAX, NULL, NULL, 0);
    if (rv < 0) {
        result = PLX_ERR_IO;
    }

out:
    return result;
}

/* 根据动态固定容量预留一个消息槽，慢订阅者触发 AGAIN。 */
static int plx_shm_reserve(plx_shm_ring_t *ring, uint64_t *position)
{
    plx_shm_subscriber_t *subscriber = NULL;
    uint64_t tail = 0;
    uint64_t read_pos = 0;
    uint64_t slowest = 0;
    uint32_t active = 0u;
    size_t index = 0u;
    int result = PLX_OK;

    tail = atomic_load_explicit(&ring->write_pos, memory_order_acquire);
    for (;;) {
        slowest = tail;
        active = 0u;
        for (index = 0u; index < PLX_SHM_MAX_SUBSCRIBERS; index++) {
            subscriber = &ring->subscribers[index];
            if (atomic_load_explicit(&subscriber->state, memory_order_acquire) !=
                PLX_SHM_SUB_ACTIVE) {
                continue;
            }
            active++;
            read_pos = atomic_load_explicit(&subscriber->read_pos, memory_order_acquire);
            if (read_pos <= tail && read_pos < slowest) {
                slowest = read_pos;
            }
        }
        if (active == 0u) {
            result = PLX_ERR_NOTFOUND;
            goto out;
        }
        if (tail < slowest || tail - slowest >= ring->capacity) {
            result = PLX_ERR_AGAIN;
            goto out;
        }
        if (atomic_compare_exchange_weak_explicit(&ring->write_pos, &tail,
                tail + 1u, memory_order_acq_rel, memory_order_acquire)) {
            *position = tail;
            result = PLX_OK;
            goto out;
        }
    }

out:
    return result;
}

/* 从当前订阅游标读取已提交 payload，直接以共享地址同步回调。 */
static int plx_shm_receive(plx_ctx_t *plx, bool *received)
{
    plx_shm_state_t *state = plx->backend_state;
    plx_shm_ring_t *ring = state->subscription->ring;
    plx_shm_subscriber_t *subscriber = &ring->subscribers[state->subscriber_index];
    plx_shm_slot_t *slots = (plx_shm_slot_t *)(ring + 1);
    plx_shm_slot_t *slot = NULL;
    plx_msg_t message;
    uint64_t position = 0;
    uint64_t sequence = 0;
    uint32_t payload_len = 0u;
    int result = PLX_OK;

    *received = false;
    (void)memset(&message, 0, sizeof(message)); /* 返回值仅为目标地址。 */
    position = atomic_load_explicit(&subscriber->read_pos, memory_order_relaxed);
    slot = &slots[position % ring->capacity];
    sequence = atomic_load_explicit(&slot->sequence, memory_order_acquire);
    if (sequence != position + 1u) {
        goto out;
    }
    payload_len = slot->payload_len;
    if (payload_len > PLX_MAX_PAYLOAD) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    message.topic = plx->topic;
    message.data = slot->payload;
    message.len = payload_len;
    plx->callback(&message, plx->user_data);
    atomic_store_explicit(&subscriber->read_pos, position + 1u,
                          memory_order_release);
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
    state->subscriber_index = SIZE_MAX;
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
    int result = PLX_OK;
    int rv = 0;

    if (state == NULL) {
        goto out;
    }
    if (state->subscription != NULL) {
        result = plx_backend_unsubscribe(plx);
        (void)result; /* destroy 继续释放其余本地映射。 */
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
        result = entry->requested_size == max_size ? PLX_OK : PLX_ERR_INVAL;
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
 * 返回值：成功 PLX_OK，未初始化 NOTFOUND，慢订阅者 AGAIN，其他失败为负数。
 * 备注：发布路径不再 shm_open/mmap，业务数据不经过 daemon 或 socket。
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
    size_t index = 0u;
    int rv = 0;
    int result = PLX_OK;

    entry = plx_shm_find_topic(state, topic);
    if (entry == NULL) {
        result = PLX_ERR_NOTFOUND;
        goto out;
    }
    ring = entry->ring;
    result = plx_shm_lock(state->arena_fd, LOCK_SH);
    if (result != PLX_OK) {
        goto out;
    }
    result = plx_shm_reserve(ring, &position);
    if (result == PLX_ERR_NOTFOUND) {
        result = PLX_OK;
        goto unlock;
    }
    if (result != PLX_OK) {
        goto unlock;
    }
    slots = (plx_shm_slot_t *)(ring + 1);
    slot = &slots[position % ring->capacity];
    if (len > 0u) {
        (void)memcpy(slot->payload, data, len); /* 返回值仅为目标地址。 */
    }
    slot->payload_len = (uint32_t)len;
    atomic_store_explicit(&slot->sequence, position + 1u, memory_order_release);
    for (index = 0u; index < PLX_SHM_MAX_SUBSCRIBERS; index++) {
        if (atomic_load_explicit(&ring->subscribers[index].state,
                                 memory_order_acquire) == PLX_SHM_SUB_ACTIVE) {
            rv = plx_shm_wake(&ring->subscribers[index]);
            if (rv != PLX_OK && result == PLX_OK) {
                result = rv;
            }
        }
    }

unlock:
    rv = plx_shm_unlock(state->arena_fd);
    if (rv != PLX_OK && result == PLX_OK) {
        result = rv;
    }
out:
    return result;
}

/*
 * 功能：在已初始化的 daemon topic 区域登记一个固定订阅槽。
 * 入参 plx：公共层已写入 topic 与回调的上下文。
 * 返回值：成功 PLX_OK，未初始化 NOTFOUND，槽满 AGAIN，其他失败为负数。
 * 备注：新订阅从当前 write_pos 开始，不接收历史消息。
 */
int plx_backend_subscribe(plx_ctx_t *plx)
{
    plx_shm_state_t *state = plx->backend_state;
    plx_shm_ring_t *ring = NULL;
    plx_shm_subscriber_t *subscriber = NULL;
    uint64_t position = 0u;
    uint32_t expected = PLX_SHM_SUB_FREE;
    size_t index = 0u;
    bool registered = false;
    int rv = 0;
    int result = PLX_OK;

    if (state->subscription != NULL || state->subscriber_index != SIZE_MAX) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    state->subscriber_index = SIZE_MAX;
    state->subscription = plx_shm_find_topic(state, plx->topic);
    if (state->subscription == NULL) {
        result = PLX_ERR_NOTFOUND;
        goto out;
    }
    ring = state->subscription->ring;
    result = plx_shm_lock(state->arena_fd, LOCK_EX);
    if (result != PLX_OK) {
        goto subscribe_fail;
    }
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
                                      (uint64_t)(uintptr_t)state;
            atomic_store_explicit(&subscriber->state, PLX_SHM_SUB_ACTIVE,
                                  memory_order_release);
            state->subscriber_index = index;
            registered = true;
            break;
        }
    }
    if (!registered) {
        result = PLX_ERR_AGAIN;
        goto unlock_fail;
    }
    (void)atomic_fetch_add_explicit(&ring->active_subscribers, 1u,
                                    memory_order_release);
    result = plx_shm_unlock(state->arena_fd);
    if (result != PLX_OK) {
        goto registered_fail;
    }
    goto out;

registered_fail:
    atomic_store_explicit(&subscriber->state, PLX_SHM_SUB_FREE, memory_order_release);
    (void)atomic_fetch_sub_explicit(&ring->active_subscribers, 1u,
                                    memory_order_acq_rel);
    state->subscriber_index = SIZE_MAX;
    goto subscribe_fail;
unlock_fail:
    rv = plx_shm_unlock(state->arena_fd);
    (void)rv; /* 保留原始注册错误。 */
subscribe_fail:
    state->subscription = NULL;
    state->subscriber_index = SIZE_MAX;
out:
    return result;
}

/*
 * 功能：释放固定订阅槽，保留 daemon 分配的 topic 区域供后续使用。
 * 入参 plx：持有有效订阅的上下文。
 * 返回值：成功 PLX_OK，状态或锁操作失败返回负数。
 * 备注：客户端不释放 topic 区域，也不 shm_unlink 全局 arena。
 */
int plx_backend_unsubscribe(plx_ctx_t *plx)
{
    plx_shm_state_t *state = plx->backend_state;
    plx_shm_ring_t *ring = NULL;
    plx_shm_subscriber_t *subscriber = NULL;
    uint32_t previous = 0u;
    int rv = 0;
    int result = PLX_OK;

    if (state == NULL) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    if (state->subscription == NULL) {
        state->subscriber_index = SIZE_MAX;
        goto out;
    }
    if (state->subscriber_index >= PLX_SHM_MAX_SUBSCRIBERS) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    ring = state->subscription->ring;
    result = plx_shm_lock(state->arena_fd, LOCK_EX);
    if (result != PLX_OK) {
        goto out;
    }
    subscriber = &ring->subscribers[state->subscriber_index];
    atomic_store_explicit(&subscriber->read_pos,
        atomic_load_explicit(&ring->write_pos, memory_order_acquire),
        memory_order_release);
    atomic_store_explicit(&subscriber->waiting, 0u, memory_order_release);
    atomic_store_explicit(&subscriber->state, PLX_SHM_SUB_FREE, memory_order_release);
    previous = atomic_load_explicit(&ring->active_subscribers,
                                    memory_order_acquire);
    if (previous == 0u) {
        result = PLX_ERR_IO;
    } else {
        previous = atomic_fetch_sub_explicit(&ring->active_subscribers, 1u,
                                             memory_order_acq_rel);
        if (previous == 0u) {
            (void)atomic_fetch_add_explicit(&ring->active_subscribers, 1u,
                                            memory_order_acq_rel);
            result = PLX_ERR_IO;
        }
    }
    rv = plx_shm_unlock(state->arena_fd);
    if (rv != PLX_OK && result == PLX_OK) {
        result = rv;
    }
    state->subscription = NULL;
    state->subscriber_index = SIZE_MAX;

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
    plx_shm_subscriber_t *subscriber = NULL;
    struct timespec deadline;
    struct timespec remaining;
    uint32_t expected = 0u;
    uint32_t handled = 0u;
    bool received = false;
    bool expired = false;
    long rv = 0;
    int result = PLX_OK;

    if (state == NULL || state->subscription == NULL ||
        state->subscriber_index >= PLX_SHM_MAX_SUBSCRIBERS) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    subscriber = &state->subscription->ring->subscribers[state->subscriber_index];
    (void)memset(&deadline, 0, sizeof(deadline)); /* 返回值仅为目标地址。 */
    (void)memset(&remaining, 0, sizeof(remaining)); /* 返回值仅为目标地址。 */
    if (timeout_ms > 0) {
        result = plx_shm_deadline(timeout_ms, &deadline);
        if (result != PLX_OK) {
            goto out;
        }
    }
    for (;;) {
        while (handled < PLX_POLL_BATCH) {
            result = plx_shm_receive(plx, &received);
            if (result != PLX_OK) {
                if (atomic_load_explicit(&subscriber->waiting,
                                         memory_order_relaxed) != 0u) {
                    atomic_store_explicit(&subscriber->waiting, 0u,
                                          memory_order_release);
                }
                goto out;
            }
            if (!received) {
                break;
            }
            handled++;
        }
        if (handled > 0u) {
            atomic_store_explicit(&subscriber->waiting, 0u, memory_order_release);
            result = 1;
            goto out;
        }
        if (timeout_ms == 0) {
            result = 0;
            goto out;
        }
        atomic_store_explicit(&subscriber->waiting, 1u, memory_order_release);
        expected = atomic_load_explicit(&subscriber->wake_sequence,
                                        memory_order_acquire);
        result = plx_shm_receive(plx, &received);
        if (result != PLX_OK) {
            goto out;
        }
        if (received) {
            handled++;
            continue;
        }
        if (timeout_ms > 0) {
            result = plx_shm_remaining(&deadline, &remaining, &expired);
            if (result != PLX_OK) {
                goto out;
            }
            if (expired) {
                atomic_store_explicit(&subscriber->waiting, 0u, memory_order_release);
                result = 0;
                goto out;
            }
        }
        rv = syscall(SYS_futex, (uint32_t *)(void *)&subscriber->wake_sequence,
                     FUTEX_WAIT, expected,
                     timeout_ms > 0 ? &remaining : NULL, NULL, 0);
        atomic_store_explicit(&subscriber->waiting, 0u, memory_order_release);
        if (rv == 0 || errno == EAGAIN) {
            continue;
        }
        if (errno == ETIMEDOUT) {
            result = 0;
            goto out;
        }
        if (errno != EINTR) {
            result = PLX_ERR_IO;
            goto out;
        }
    }

out:
    return result;
}
