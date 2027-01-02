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
 *   2026-12-28 v14 仅保留发布者直唤。
 *   2026-12-30 v15 引入 62 位提交版本、独立通知表、快照和大对象读者保护。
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


/* 选槽 CAS 争用重试上限；超过后返回 PLX_ERR_BUSY，不阻塞其他写者。 */
#define PLX_SHM_CLAIM_RETRIES 64u
/* 读者重试上限；防止极端并发下自旋无界。 */
#define PLX_SHM_READ_RETRIES 8u
#define PLX_SHM_FALLBACK_NS (10L * 1000L * 1000L)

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

#define PLX_PAGE_BUCKETS 1024u

typedef struct plx_page_s {
    struct plx_page_s *next;
    uint64_t offset;
    size_t refs, size;
    uint8_t *base;
} plx_page_t;

typedef struct plx_large_mapping_s {
    uint8_t *base;
    uint32_t connection_id;
    int fd;
    size_t reserved[PLX_SHM_SLOT_COUNT];
} plx_large_mapping_t;

/* A released directory slot can be reused before pruning this list. Keep
 * the bucket bits and unmapping information independent of shared data. */
struct plx_shm_topic_s {
    plx_shm_ring_t *ring;
    plx_meta_t *meta;
    union {
        plx_page_t *page;
        size_t region_size;
    };
    uint64_t generation;
    uint32_t requested_size;
    uint32_t hash : 28;
    uint32_t explicit_init : 1;
    uint32_t watched : 1;
    uint32_t packed : 1;
    uint32_t mirror : 1;
    plx_large_mapping_t large[];
};

#define PLX_HASH_MASK UINT32_C(0x0fffffff)
_Static_assert(PLXD_META_COUNT * 2u <= PLX_HASH_MASK + 1u, "bucket hash width");
_Static_assert(PLX_LARGE_MAX <= UINT32_MAX, "mapping size width");

static const char *plx_entry_name(const plx_shm_topic_t *entry)
{
    unsigned index = entry->meta->index;
    return plx_name(entry->meta - index, index);
}

static bool plx_is_large(const plx_shm_topic_t *entry)
{
    return entry->requested_size >= PLX_LARGE_THRESHOLD;
}

/* 统计位图中的等待者数量。 */
static uint32_t plx_shm_waiter_total(const plx_meta_t *ring)
{
    uint32_t total = 0u;
    size_t index = 0u;
    uint64_t word = 0u;

    for (uint64_t used = atomic_load(&ring->segments); used; used &= used - 1u) {
        index = __builtin_ctzll(used);
        word = atomic_load_explicit(&plx_segment(ring, index)->waiters, memory_order_acquire);
        while (word != 0u) {
            word &= word - 1u;
            total++;
        }
    }
    return total;
}

/* 置位本连接在该 topic 上的等待位；每个去重 ring 独立置位。 */
static void plx_shm_waiter_enter(plx_shm_state_t *state, plx_meta_t *ring)
{
    uint64_t mask = UINT64_C(1) << (state->connection_id % 64u);

    /* 返回的旧位图仅用于诊断，置位本身即完成等待登记。 */
    (void)atomic_fetch_or_explicit(
        &plx_segment(ring, state->connection_id / 64u)->waiters, mask,
        memory_order_seq_cst);
}

/* 撤销本连接在该 topic 上的等待位；每个去重 ring 独立清位。 */
static void plx_shm_waiter_leave(plx_shm_state_t *state, plx_meta_t *ring)
{
    uint64_t mask = UINT64_C(1) << (state->connection_id % 64u);

    /* 返回的旧位图仅用于诊断，清位本身即撤销等待登记。 */
    (void)atomic_fetch_and_explicit(
        &plx_segment(ring, state->connection_id / 64u)->waiters, ~mask,
        memory_order_acq_rel);
}

/* 控制面失败后上下文失效：已有映射不得再使用旧连接 ID 写位图或占槽。 */
static bool plx_shm_state_ok(const plx_shm_state_t *state)
{
    return !state->invalid;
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

/* 校验 daemon 返回的 ring 布局、固定 4 槽容量和原子能力。 */
static int plx_shm_validate(const plx_shm_ring_t *ring, uint64_t region_size,
                            uint64_t capacity, const char *topic, size_t size)
{
    uint64_t topic_hash = 0u;
    uint32_t ring_state = 0u;
    bool atomics_lock_free = false;
    int result = PLX_OK;

    atomics_lock_free = atomic_is_lock_free(&ring->ctrl) &&
                        atomic_is_lock_free(&ring->owner[0]) &&
                        atomic_is_lock_free(&ring->pub_seq) &&
                        atomic_is_lock_free(&ring->generation);
    if (!atomics_lock_free) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    /* 头部字段必须与本进程编译期的协议版本一致。 */
    if (ring->magic != PLX_SHM_PROTOCOL_MAGIC ||
        ring->version != PLX_SHM_PROTOCOL_VERSION ||
        ring->header_size != (size <= 8u ? sizeof(*ring) : PLX_REGULAR_HEADER) ||
        ring->payload_capacity != plx_payload_limit(size) ||
        ring->mapping_size != region_size ||
        ring->capacity != PLX_SHM_SLOT_COUNT ||
        capacity != PLX_SHM_SLOT_COUNT) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    /* topic 标识必须匹配，且 ring 已由 daemon 发布为就绪。 */
    topic_hash = plx_internal_topic_hash(topic);
    ring_state = atomic_load_explicit(&ring->state, memory_order_acquire);
    if (ring->topic_hash != topic_hash ||
        ring_state != PLX_SHM_RING_READY) {
        result = PLX_ERR_PROTO;
    }

out:
    return result;
}

/* 判断客户端缓存的 topic 映射是否仍指向 daemon 当前代际。 */
static bool plx_shm_topic_ready(const plx_shm_topic_t *entry)
{
    return entry != NULL && entry->ring != NULL && entry->meta->generation == entry->generation &&
           atomic_load_explicit(&entry->ring->state, memory_order_acquire) ==
               PLX_SHM_RING_READY &&
           atomic_load_explicit(&entry->ring->generation, memory_order_acquire) ==
               entry->generation;
}

/* The table owns each mapping once. Rehashing only moves pointers, so
 * subscriptions and last_topic keep stable addresses. A removed slot
 * cannot end a probe until the next rebuild. */
static plx_shm_topic_t plx_removed;

static void plx_index_place(plx_shm_state_t *s, plx_shm_topic_t *entry)
{
    size_t mask = s->bucket_count - 1u;
    size_t pos = entry->hash & mask;
    while (s->buckets[pos] && s->buckets[pos] != &plx_removed) {
        pos = (pos + 1u) & mask;
    }
    s->occupied += s->buckets[pos] == NULL;
    s->buckets[pos] = entry;
}

/* At least a quarter of the buckets remain empty. If churn filled the
 * table with removed slots, rehash without growing it. */
static bool plx_index_add(plx_shm_state_t *s, plx_shm_topic_t *entry)
{
    size_t old_count = s->bucket_count;
    if (s->occupied >= old_count * 3u / 4u) {
        size_t count = s->topic_count < old_count / 2u ? old_count : old_count * 2u;
        plx_shm_topic_t **old = s->buckets;
        if (!count) {
            count = 32u;
        }
        plx_shm_topic_t **table = calloc(count, sizeof(*table));
        if (!table) {
            return false;
        }
        s->buckets = table;
        s->bucket_count = count;
        s->occupied = 0u;
        for (size_t i = 0; i < old_count; i++) {
            if (old[i] && old[i] != &plx_removed) {
                plx_index_place(s, old[i]);
            }
        }
        free(old);
    }
    plx_index_place(s, entry);
    s->topic_count++;
    return true;
}

static plx_shm_topic_t *plx_shm_find_topic(plx_shm_state_t *state, const char *topic)
{
    if (state->last_topic && !strcmp(plx_entry_name(state->last_topic), topic)) {
        return state->last_topic;
    }
    if (state->bucket_count) {
        size_t mask = state->bucket_count - 1u;
        uint32_t hash = plx_internal_topic_hash(topic) & PLX_HASH_MASK;
        for (size_t pos = hash & mask; state->buckets[pos]; pos = (pos + 1u) & mask) {
            plx_shm_topic_t *p = state->buckets[pos];
            if (p != &plx_removed && p->hash == hash && !strcmp(plx_entry_name(p), topic)) {
                state->last_topic = p;
                return p;
            }
        }
    }
    return NULL;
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
    result = plx_internal_name(path, sizeof(path), PLXD_SOCKET_PATH_FORMAT);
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

void plx_backend_invalidate(plx_shm_state_t *state)
{
    state->invalid = true;
    if (state->control_fd >= 0) {
        (void)shutdown(state->control_fd, SHUT_RDWR);
    }
    plx_shm_control_close(state);
}

/* 通过进程级 SOCK_SEQPACKET 控制连接申请固定 topic 区域。 */
static int plx_shm_request_topic(plx_shm_state_t *state, const char *topic,
                                 size_t max_size, uint32_t operation,
                                 plxd_init_response_t *response, int fds[3])
{
    union { struct cmsghdr align; char bytes[CMSG_SPACE(sizeof(int) * 3u)]; } control;
    struct iovec iov = {response, sizeof(*response)};
    struct msghdr msg = {0};
    struct cmsghdr *cmsg = NULL;
    size_t count = 0u;
    plxd_init_request_t request;
    ssize_t io_size = 0;
    int result = PLX_OK;

    memset(&request, 0, sizeof(request));
    memset(response, 0, sizeof(*response));
    request.magic = PLX_SHM_PROTOCOL_MAGIC;
    request.version = PLX_SHM_PROTOCOL_VERSION;
    request.request_size = sizeof(request);
    request.operation = operation;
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
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1u;
    msg.msg_control = control.bytes;
    msg.msg_controllen = CMSG_LEN(sizeof(int) * 3u);
    do {
        io_size = recvmsg(state->control_fd, &msg, MSG_TRUNC | MSG_CMSG_CLOEXEC);
    } while (io_size < 0 && errno == EINTR);
    if (io_size > 0) {
        cmsg = CMSG_FIRSTHDR(&msg);
        if (cmsg != NULL && cmsg->cmsg_level == SOL_SOCKET && cmsg->cmsg_type == SCM_RIGHTS) {
            count = (cmsg->cmsg_len - CMSG_LEN(0)) / sizeof(int);
            if (count > 3u) {
                count = 3u;
            }
            memcpy(fds, CMSG_DATA(cmsg), count * sizeof(int));
        }
    }
    if (operation == PLXD_OP_ENSURE_TOPIC && response->status == PLX_OK) {
        uint64_t size = response->topic_size;
        if ((!plx_small(size) && size < PLX_SHM_MIN_REGION_SIZE) ||
            size > PLX_LARGE_MAX || size > SIZE_MAX / PLX_SHM_SLOT_COUNT ||
            max_size > plx_payload_limit(size)) {
            result = PLX_ERR_PROTO;
            goto close_fail;
        }
        max_size = (size_t)size;
    }
    if (io_size != (ssize_t)sizeof(*response) || (msg.msg_flags & MSG_CTRUNC) ||
        (response->status == PLX_OK && count != (max_size >= PLX_LARGE_THRESHOLD ? 3u : 2u)) ||
        response->meta_index >= PLXD_META_COUNT ||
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
    plx_backend_invalidate(state);
out:
    return result;
}

/* 一个上下文内，同一文件页只映射一次。映射生命周期独立于每个 topic 的代际。 */
static int plx_acquire_page(plx_shm_state_t *state, int fd, uint64_t offset,
                            size_t size, plx_page_t **out)
{
    if (!state->pages) {
        state->pages = calloc(PLX_PAGE_BUCKETS, sizeof(*state->pages));
        if (!state->pages) {
            return PLX_ERR_NOMEM;
        }
    }
    plx_page_t **head = &state->pages[offset / size % PLX_PAGE_BUCKETS];
    for (plx_page_t *page = *head; page; page = page->next) {
        if (page->offset == offset) {
            page->refs++;
            *out = page;
            return PLX_OK;
        }
    }
    plx_page_t *page = malloc(sizeof(*page));
    if (!page) {
        return PLX_ERR_NOMEM;
    }
    uint8_t *base = mmap(NULL, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, (off_t)offset);
    if (base == MAP_FAILED) {
        free(page);
        return PLX_ERR_IO;
    }
    *page = (plx_page_t){*head, offset, 1u, size, base};
    *out = *head = page;
    return PLX_OK;
}

static void plx_release_mapping(plx_shm_state_t *state, plx_page_t *page,
                                plx_shm_ring_t *ring, size_t size)
{
    if (!page) {
        (void)munmap(ring, size);
    } else if (!--page->refs) {
        plx_page_t **link = &state->pages[page->offset / page->size % PLX_PAGE_BUCKETS];
        while (*link != page) {
            link = &(*link)->next;
        }
        *link = page->next;
        (void)munmap(page->base, page->size);
        free(page);
    }
}

/* 申请并映射一个固定 topic 区域，加入上下文缓存。 */
static int plx_shm_map_topic(plx_shm_state_t *state, const char *topic,
                             size_t max_size, plx_subscription_t *watch, uint32_t operation)
{
    plxd_init_response_t response;
    plx_shm_topic_t *entry = NULL;
    struct stat info;
    plx_shm_ring_t *ring = MAP_FAILED;
    plx_page_t *page = NULL;
    int fds[3] = {-1, -1, -1};
    size_t i = 0u;
    uint8_t *large = NULL;
    size_t page_size = 0u;
    size_t mapping_size = 0u;
    off_t mapping_offset = 0;
    int rv = 0;
    int result = PLX_OK;

    memset(&response, 0, sizeof(response));
    memset(&info, 0, sizeof(info));
    result = plx_shm_request_topic(state, topic, max_size, operation, &response, fds);
    if (result != PLX_OK) {
        goto out;
    }
    if (operation == PLXD_OP_ENSURE_TOPIC) {
        max_size = (size_t)response.topic_size;
    }
    if (watch) {
        if (response.watch_slot >= PLX_MAX_SUBSCRIPTIONS || response.region_size) {
            result = PLX_ERR_PROTO;
            goto out;
        }
        watch->registration->set_slot = (uint32_t)response.watch_slot;
    }
    if (state->meta == NULL) {
        if (fstat(fds[1], &info) < 0 || info.st_size != (off_t)PLXD_META_BYTES) {
            result = PLX_ERR_PROTO;
            goto out;
        }
        state->meta = mmap(NULL, PLXD_META_BYTES, PROT_READ | PROT_WRITE, MAP_SHARED, fds[1], 0);
        if (state->meta == MAP_FAILED) {
            state->meta = NULL;
            result = PLX_ERR_IO;
            goto out;
        }
    }
    if (watch) {
        goto out;
    }
    result = plx_shm_page_size(&page_size);
    if (result != PLX_OK) {
        goto out;
    }
    size_t unit = plx_subpage_bytes(max_size);
    bool packed = unit && unit < page_size;
    size_t within = response.offset % page_size;
    if ((max_size < PLX_LARGE_THRESHOLD && response.region_size < max_size) ||
        response.region_size < plx_ring_bytes(max_size) ||
        (packed ? (within % unit || within + unit > page_size ||
                   response.region_size != plx_subpage_span(unit, within, page_size)) :
                  (within || response.region_size % page_size)) ||
        response.offset < page_size ||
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
    rv = fstat(fds[0], &info);
    if (rv < 0 || info.st_size < 0 ||
        response.offset > UINT64_MAX - response.region_size ||
        (uint64_t)info.st_size < response.offset + response.region_size) {
        result = PLX_ERR_IO;
        goto out;
    }
    if (packed) {
        size_t delta = response.offset % page_size;
        uint64_t base = response.offset - delta;
        if (base + page_size > (uint64_t)info.st_size) {
            result = PLX_ERR_PROTO;
            goto out;
        }
        result = plx_acquire_page(state, fds[0], base, page_size, &page);
        if (result != PLX_OK) {
            goto out;
        }
        ring = (plx_shm_ring_t *)(page->base + delta);
    } else {
        ring = mmap(NULL, mapping_size, PROT_READ | PROT_WRITE, MAP_SHARED,
                    fds[0], mapping_offset);
        if (ring == MAP_FAILED) {
            result = PLX_ERR_IO;
            goto out;
        }
    }
    result = plx_shm_validate(ring, response.region_size, response.capacity, topic, max_size);
    if (result != PLX_OK) {
        goto map_fail;
    }
    if (state->meta[response.meta_index].generation != atomic_load(&ring->generation) ||
        strncmp(plx_name(state->meta, response.meta_index), topic, PLX_MAX_TOPIC + 1u) != 0) {
        result = PLX_ERR_PROTO;
        goto map_fail;
    }
    if (fds[2] >= 0) {
        if (max_size > SIZE_MAX / PLX_SHM_SLOT_COUNT || fstat(fds[2], &info) < 0 ||
            (uint64_t)info.st_size != max_size * PLX_SHM_SLOT_COUNT) {
            result = PLX_ERR_LIMIT;
            goto map_fail;
        }
        large = mmap(NULL, max_size * PLX_SHM_SLOT_COUNT, PROT_READ | PROT_WRITE, MAP_SHARED, fds[2], 0);
        if (large == MAP_FAILED) {
            result = PLX_ERR_NOMEM;
            goto map_fail;
        }
    }
    entry = calloc(1u, sizeof(*entry) + (large ? sizeof(*entry->large) : 0u));
    if (entry == NULL) {
        result = PLX_ERR_NOMEM;
        goto map_fail;
    }
    entry->hash = ring->topic_hash & PLX_HASH_MASK;
    if (!plx_index_add(state, entry)) {
        free(entry);
        result = PLX_ERR_NOMEM;
        goto map_fail;
    }
    entry->requested_size = (uint32_t)max_size;
    entry->explicit_init = operation != PLXD_OP_MAP;
    entry->packed = packed;
    entry->mirror = ring->mirror != 0u;
    if (packed) {
        entry->page = page;
    } else {
        entry->region_size = mapping_size;
    }
    entry->generation = atomic_load_explicit(&ring->generation,
                                             memory_order_acquire);
    entry->ring = ring;
    entry->meta = &state->meta[response.meta_index];
    if (large) {
        entry->large->connection_id = state->connection_id;
        entry->large->fd = fds[2];
        entry->large->base = large;
        fds[2] = -1;
    }
    state->last_topic = entry;
    goto out;

map_fail:
    if (large != NULL && large != MAP_FAILED) {
        (void)munmap(large, max_size * PLX_SHM_SLOT_COUNT);
    }
    plx_release_mapping(state, page, ring, mapping_size);
out:
    /* A successful reply already holds references on the server. If
     * mapping failed, disconnect instead of silently leaking its quota. */
    if (result != PLX_OK && response.status == PLX_OK && fds[0] >= 0) {
        plx_backend_invalidate(state);
    }
    for (i = 0u; i < 3u; i++) {
        if (fds[i] >= 0) {
            (void)close(fds[i]);
        }
    }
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
        atomic_store_explicit(&slot->words[PLX_PAYLOAD_WORD + index], word, memory_order_relaxed);
    }
#else
    if (len > 0u) {
        memcpy((void *)(slot->words + PLX_PAYLOAD_WORD), data, len);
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
        word = atomic_load_explicit(&slot->words[PLX_PAYLOAD_WORD + index], memory_order_relaxed);
        chunk = len - index * sizeof(uint64_t);
        if (chunk > sizeof(uint64_t)) {
            chunk = sizeof(uint64_t);
        }
        memcpy(dst + index * sizeof(uint64_t), &word, chunk);
    }
#else
    if (len > 0u) {
        memcpy(dst, (const void *)(slot->words + PLX_PAYLOAD_WORD), len);
    }
#endif
}

uint64_t plx_now_ns(void)
{
    struct timespec ts;
    uint64_t ns = 0u;

    if (clock_gettime(CLOCK_MONOTONIC, &ts) == 0) {
        ns = (uint64_t)ts.tv_sec * UINT64_C(1000000000) + ts.tv_nsec;
    }
    return ns;
}

/* SC pairs the pin scan with the reader's recheck after setting its bit. */
static bool plx_slot_pinned(const plx_shm_topic_t *entry, uint32_t idx)
{
    size_t i = 0u;
    bool pinned = false;

    if (plx_is_large(entry)) {
        for (i = 0u; i < PLX_SHM_WAITER_WORDS; i++) {
            if (atomic_load(&plx_pins(entry->meta)->readers[idx][i]) != 0u) {
                pinned = true;
                break;
            }
        }
    }
    return pinned;
}

/* Acquire an owner, then recheck the active index before touching the slot.
 * An acquire on owner observes the preceding owner's release after publication.
 * Only the owner can advance ctrl to refer to its slot. */
static bool plx_shm_acquire_slot(plx_shm_topic_t *entry, uint32_t owner_token,
                                 uint32_t *slot_idx_out)
{
    uint32_t active, retry, step, idx, start;
    uint16_t expected;
    bool raced;
    bool acquired = false;
    plx_shm_ring_t *ring = entry->ring;

    for (retry = 0u; retry < PLX_SHM_CLAIM_RETRIES; ++retry) {
        active = PLX_TB_ACTIVE(atomic_load_explicit(&ring->ctrl, memory_order_acquire));
        start = (owner_token + retry) % (PLX_SHM_SLOT_COUNT - 1u);
        raced = false;
        for (step = 0u; step < PLX_SHM_SLOT_COUNT - 1u; ++step) {
            idx = (active + 1u + ((start + step) % (PLX_SHM_SLOT_COUNT - 1u))) %
                  PLX_SHM_SLOT_COUNT;
            if (atomic_load_explicit(&ring->owner[idx], memory_order_relaxed)) {
                continue;
            }
            expected = 0;
            if (!atomic_compare_exchange_strong_explicit(&ring->owner[idx], &expected,
                    owner_token, memory_order_acq_rel, memory_order_relaxed)) {
                raced = true;
                continue;
            }
            if (idx != PLX_TB_ACTIVE(atomic_load(&ring->ctrl)) && !plx_slot_pinned(entry, idx)) {
                *slot_idx_out = idx;
                acquired = true;
                goto out;
            }
            atomic_store_explicit(&ring->owner[idx], 0u, memory_order_release);
            raced = true;
        }
        if (!raced) {
            break;
        }
        PLX_CPU_PAUSE();
    }
out:
    return acquired;
}

/* 发布者直接唤醒等待者；先递增门铃，再检查位图。 */
void plx_notify_local(plx_meta_t *meta, unsigned index)
{
    plx_meta_t *ring = &meta[index];
    long rv = 0;

    plx_mark_dirty(meta, index);

    (void)atomic_fetch_add_explicit(&ring->doorbell, 1u, memory_order_seq_cst);
    PLX_TEST_HOOK(PLX_TEST_STAGE_DIRECT_DOORBELL, 0u);
    if (plx_shm_has_waiters(ring)) {
        (void)atomic_fetch_add_explicit(&ring->wake_calls, 1u, memory_order_relaxed);
        rv = syscall(SYS_futex, (uint32_t *)(void *)&ring->doorbell,
                     FUTEX_WAKE, INT_MAX, NULL, NULL, 0);
        (void)rv; /* 等待者尚未入睡时返回 0。 */
    }
}

/* Only the first pending PUB posts a one-way control message. Every
 * subsequent exchange publishes its committed slot to the draining thread.
 * A full socket falls back to direct notification without blocking. */
static void plx_notify_commit(plx_shm_state_t *state, plx_shm_topic_t *entry)
{
    plx_meta_t *meta = entry->meta;
    if (meta->notify_threshold && atomic_load(&meta->notify_clients) >= meta->notify_threshold) {
        if (atomic_exchange(&meta->notify_queued, 1u)) {
            return;
        }
        plxd_set_request_t request = {
            .magic = PLXD_SET_MAGIC, .version = PLX_SHM_PROTOCOL_VERSION,
            .op = PLXD_NOTIFY, .index = meta->index, .id = entry->generation
        };
        if (send(state->control_fd, &request, sizeof(request), MSG_NOSIGNAL | MSG_DONTWAIT) ==
            (ssize_t)sizeof(request)) {
            return;
        }
        (void)atomic_exchange(&meta->notify_queued, 0u);
    }
    plx_notify_local(state->meta, meta->index);
}

/* 同时验证槽快照与选槽时的控制字，避免把已复用但尚未发布的槽当成 active。 */
static bool plx_shm_active_unchanged(const plx_shm_ring_t *ring,
                                     const plx_shm_slot_t *slot,
                                     uint64_t ctrl, uint64_t seq)
{
    atomic_thread_fence(memory_order_acquire);
    return atomic_load_explicit(&slot->seq, memory_order_acquire) == seq &&
           atomic_load_explicit(&ring->ctrl, memory_order_acquire) == ctrl;
}

/* Copy payload and its metadata under the same ctrl/seq validation.
 * Large objects are pinned only after the first stable read and rechecked. */
static int plx_read_latest(plx_shm_topic_t *entry, uint64_t cursor, void *data, size_t capacity,
                           plx_snapshot_t *info, plx_subscription_t *subscription)
{
    plx_shm_ring_t *ring = entry->ring;
    plx_shm_slot_t *slot = NULL;
    plx_msg_t msg = {0};
    uint64_t ctrl, seq, stamp, age, elapsed, now, boot;
    uint64_t mask = 0u;
    _Atomic uint64_t *pins = NULL;
    uint32_t idx, retry;
    int result = PLX_ERR_BUSY;

    for (retry = 0u; retry < PLX_SHM_READ_RETRIES; retry++) {
        ctrl = atomic_load_explicit(&ring->ctrl, memory_order_acquire);
        if (PLX_TB_VERSION(ctrl) <= cursor) {
            result = PLX_ERR_NOTFOUND;
            break;
        }
        idx = PLX_TB_ACTIVE(ctrl);
        slot = plx_slot(ring, idx);
        PLX_TEST_HOOK(PLX_TEST_STAGE_ACTIVE_READ, (uint64_t)idx);
        seq = atomic_load_explicit(&slot->seq, memory_order_acquire);
        if ((seq & 1u) != 0u) {
            PLX_CPU_PAUSE();
            continue;
        }
        info->version = seq >> 1u;
        info->len = plx_slot_length(ring, idx);
        info->remote = ring->mirror;
        stamp = atomic_load_explicit(&slot->stamp_ns, memory_order_relaxed);
        info->source_version = info->version;
        boot = age = 0u;
        if (ring->mirror) {
            plx_origin_t *src = &plx_extension(entry->meta)->origin[idx];
            info->source_version = atomic_load_explicit(&src->version, memory_order_relaxed);
            boot = atomic_load_explicit(&src->boot, memory_order_relaxed);
            age = atomic_load_explicit(&src->age_ns, memory_order_relaxed);
        }
        if (info->len <= capacity && info->len <= ring->payload_capacity) {
            if (ring->payload_capacity <= 8u) {
                uint64_t value = atomic_load_explicit(&slot->inline_data, memory_order_relaxed);
                memcpy(data, &value, info->len);
            } else {
                plx_shm_copy_from_slot(data, slot, info->len);
            }
        }
        if (!plx_shm_active_unchanged(ring, slot, ctrl, seq) || info->version != PLX_TB_VERSION(ctrl)) {
            PLX_CPU_PAUSE();
            continue;
        }
        /* A delayed first mirror refresh may contain a pre-registration PUB.
         * Keep it available to snapshots without notifying this subscription. */
        if (subscription && entry->mirror && subscription->filter->boot == boot &&
            info->source_version <= subscription->filter->floor) {
            subscription->cursor = info->version;
            result = PLX_ERR_NOTFOUND;
            break;
        }
        msg.data = data;
        if (info->len > ring->payload_capacity && subscription != NULL) {
            if (!plx_is_large(entry) || info->len > entry->requested_size) {
                result = PLX_ERR_PROTO;
                break;
            }
            mask = UINT64_C(1) << (entry->large->connection_id % 64u);
            pins = &plx_pins(entry->meta)->readers[idx][entry->large->connection_id / 64u];
            (void)atomic_fetch_or(pins, mask);
            if (atomic_load(&ring->ctrl) != ctrl) {
                (void)atomic_fetch_and(pins, ~mask);
                pins = NULL;
                continue;
            }
            msg.data = entry->large->base + (size_t)idx * entry->requested_size;
        } else if (info->len > capacity || info->len > ring->payload_capacity) {
            result = PLX_ERR_LIMIT;
            break;
        }
        now = plx_now_ns();
        elapsed = now >= stamp ? now - stamp : 0u;
        info->age_ns = elapsed > UINT64_MAX - age ? UINT64_MAX : age + elapsed;
        if (subscription != NULL) {
            subscription->cursor = info->version;
            msg.topic = plx_entry_name(subscription->topic_entry);
            msg.len = info->len;
            msg.kind = PLX_MSG_PUB;
            msg.remote = info->remote;
            msg.version = info->version;
            msg.source_version = info->source_version;
            msg.stamp_ns = stamp;
            msg.age_ns = info->age_ns;
            subscription->registration->callback(&msg, subscription->registration->user_data);
            if (pins != NULL) {
                (void)atomic_fetch_and(pins, ~mask);
            }
        }
        result = PLX_OK;
        break;
    }
    return result;
}

static int plx_refresh_watch(plx_shm_state_t *state, plx_subscription_t *watch);

/* On a cache miss, a watch may have received its first match before poll.
 * Never mutate the list from a callback in the middle of a scan. */
static int plx_lookup_read(plx_ctx_t *plx, const char *topic, plx_shm_topic_t **entry)
{
    plx_shm_state_t *state = &plx->shm;
    plx_subscription_t *sub;

    if (state->invalid) {
        return PLX_ERR_PROTO;
    }
    *entry = plx_shm_find_topic(state, topic);
    if (!*entry && !atomic_load(&plx->poll_guard)) {
        for (sub = plx->subscriptions; sub; sub = sub->next) {
            if (!sub->topic_entry && sub->registration->watch_revision !=
                atomic_load(&state->meta[PLXD_WATCH_INDEX(state->connection_id)].watch_revision)) {
                int result = plx_refresh_watch(state, sub);
                if (result != PLX_OK) {
                    return result;
                }
                *entry = plx_shm_find_topic(state, topic);
                if (*entry) {
                    break;
                }
            }
        }
    }
    return PLX_OK;
}

/* 无游标读取，详见公共头文件。 */
int plx_snapshot(plx_ctx_t *plx, const char *topic, void *data, size_t capacity, plx_snapshot_t *info)
{
    plx_shm_topic_t *entry = NULL;
    int result = PLX_ERR_INVAL;

    if (plx != NULL && data != NULL && info != NULL && plx_internal_valid_topic(topic, NULL)) {
        result = plx_lookup_read(plx, topic, &entry);
        if (result == PLX_OK) {
            result = plx_backend_snapshot_entry(plx, entry, data, capacity, info);
        }
    }
    return result;
}

int plx_backend_snapshot_entry(plx_ctx_t *plx, plx_shm_topic_t *entry, void *data,
                               size_t capacity, plx_snapshot_t *info)
{
    if (plx->shm.invalid) {
        return PLX_ERR_PROTO;
    }
    if (!plx_shm_topic_ready(entry)) {
        return PLX_ERR_NOTFOUND;
    }
    return plx_read_latest(entry, 0u, data, capacity, info, NULL);
}

/* Expose the same confirmed remote count a new SET would capture. */
int plx_topic_targets(plx_ctx_t *plx, const char *topic)
{
    if (!plx || !plx_internal_valid_topic(topic, NULL)) {
        return PLX_ERR_INVAL;
    }
    if (plx->shm.invalid) {
        return PLX_ERR_PROTO;
    }
    plx_shm_topic_t *entry = plx_shm_find_topic(&plx->shm, topic);
    if (!plx_shm_topic_ready(entry)) {
        return PLX_ERR_NOTFOUND;
    }
    return (int)PLXD_SET_REMOTE(atomic_load(&entry->meta->set_members));
}

static int plx_lookup_write(plx_ctx_t *plx, const char *topic, size_t len,
                            plx_shm_topic_t **out);

/* SET has an independent cursor. A PUB or snapshot can never satisfy its ACK. */
int plx_backend_set(plx_ctx_t *plx, const char *topic, const void *data, size_t len,
                    int timeout_ms, bool wait_only)
{
    plx_shm_state_t *state = &plx->shm;
    plx_shm_topic_t *entry = NULL;
    plxd_set_request_t request = {0};
    int result = PLX_ERR_NOTFOUND;

    if (wait_only) {
        if (state->invalid) {
            return PLX_ERR_PROTO;
        }
        entry = plx_shm_find_topic(state, topic);
    } else {
        int rc = plx_lookup_write(plx, topic, len, &entry);
        if (rc != PLX_OK) {
            return rc;
        }
    }
    if (plx_shm_topic_ready(entry)) {
        if (entry->ring->mirror || len > entry->ring->payload_capacity) {
            result = PLX_ERR_INVAL;
            goto out;
        }
        request.op = PLXD_SET_BEGIN;
        request.index = (uint32_t)(entry->meta - state->meta);
        request.len = (uint32_t)len;
        result = plx_set_submit(state, entry->meta, wait_only ? NULL : &request,
                                plx_shm_set_slot(entry->ring), data, timeout_ms);
    }
out:
    return result;
}

/* The callback runs on a private copy. Late ACKs carry the old delivery ID. */
static int plx_receive_set(plx_shm_state_t *state, plx_subscription_t *subscription,
                           bool *received)
{
    plxd_set_request_t request = {0};
    plxd_set_reply_t reply;
    plx_msg_t msg = {0};
    int result;

    request.op = PLXD_SET_READ;
    request.index = (uint32_t)(subscription->topic_entry->meta - state->meta);
    request.slot = subscription->registration->set_slot;
    result = plx_set_control(state, &request, &reply);
    if (result == PLX_OK) {
        request.id = reply.id;
        msg.topic = plx_entry_name(subscription->topic_entry);
        msg.data = reply.data;
        msg.len = reply.len;
        msg.kind = PLX_MSG_SET;
        msg.remote = subscription->topic_entry->ring->mirror;
        msg.delivery_id = reply.id;
        subscription->registration->callback(&msg, subscription->registration->user_data);
        *received = true;
        request.op = PLXD_SET_ACK;
        result = plx_set_control(state, &request, &reply);
    }
    return result == PLX_ERR_NOTFOUND ? PLX_OK : result;
}

/* Capture one acknowledged registration, including both parts of the
 * source watermark. After this point later registrations are independent. */
static bool plx_filter_ready(const plx_receipt_t *receipt, uint32_t ack, plx_subscription_t *subscription)
{
    uint64_t goal = subscription ? subscription->filter->revision : 1u;
    uint64_t boot, floor;

    uint64_t revision = atomic_load(&receipt->revision);
    if ((ack & 1u) || revision < goal) {
        return false;
    }
    boot = atomic_load(&receipt->boot);
    floor = atomic_load(&receipt->floor);
    if (ack != atomic_load(&receipt->ack)) {
        return false;
    }
    if (subscription) {
        subscription->filter->origin_pending = revision > goal;
        subscription->filter->boot = boot;
        subscription->filter->floor = floor;
        subscription->filter->revision = 0u;
    }
    return true;
}

/* 订阅只交付游标之后的最新样本。 */
static int plx_shm_receive(plx_shm_state_t *state, plx_subscription_t *subscription,
                           bool *received, bool *contended)
{
    plx_snapshot_t info;
    uint8_t payload[PLX_MAX_PAYLOAD];
    int result = PLX_ERR_NOTFOUND;

    *received = false;
    if (plx_shm_topic_ready(subscription->topic_entry)) {
        if (atomic_load(&plx_segment(subscription->topic_entry->meta, state->connection_id / 64u)->pending) &
            (UINT64_C(1) << (state->connection_id % 64u))) {
            result = plx_receive_set(state, subscription, received);
            if (*received || result != PLX_OK) {
                goto out;
            }
        }
        /* Registration can finish locally while the source is offline.
         * Do not turn a delayed snapshot into a new PUB in the meantime. */
        if (subscription->topic_entry->mirror && subscription->filter->revision) {
            plx_receipt_t *receipt = plx_receipt(subscription->topic_entry->meta);
            if (!plx_filter_ready(receipt, atomic_load(&receipt->ack), subscription)) {
                result = PLX_OK;
                goto out;
            }
        }
        if (subscription->topic_entry->mirror && subscription->filter->origin_pending) {
            plxd_set_request_t request = {
                .op = PLXD_SUB_ORIGIN,
                .slot = subscription->registration->set_slot,
                .index = (uint32_t)(subscription->topic_entry->meta - state->meta)
            };
            plxd_set_reply_t reply;
            result = plx_set_control(state, &request, &reply);
            if (result != PLX_OK) {
                goto out;
            }
            subscription->filter->boot = reply.id;
            subscription->filter->floor = reply.revision;
            subscription->filter->origin_pending = false;
        }
        result = plx_read_latest(subscription->topic_entry, subscription->cursor,
                                 payload, sizeof(payload), &info, subscription);
        *received = result == PLX_OK;
        if (result == PLX_ERR_BUSY) {
            *contended = true;
            result = PLX_OK;
        } else if (result == PLX_ERR_NOTFOUND) {
            result = PLX_OK;
        }
    }
out:
    return result;
}

/* The daemon has already pinned the topic and registered the SET slot.
 * Use its original cursor so a first PUB before poll is still visible. */
static int plx_add_match(plx_shm_state_t *state, plx_subscription_t *watch,
                         const plxd_match_t *match)
{
    plx_shm_topic_t *entry;
    plx_subscription_t *sub;
    const char *topic;
    int result;

    if (match->index >= PLXD_META_COUNT || !match->size) {
        return PLX_ERR_PROTO;
    }
    topic = plx_name(state->meta, match->index);
    if (!plx_internal_valid_topic(topic, NULL)) {
        return PLX_ERR_PROTO;
    }
    entry = plx_shm_find_topic(state, topic);
    if (!entry) {
        result = plx_shm_map_topic(state, topic, match->size, NULL, PLXD_OP_MAP);
        if (result != PLX_OK) {
            return result;
        }
        entry = state->last_topic;
    }
    if (!plx_shm_topic_ready(entry) || entry->meta != &state->meta[match->index]) {
        return PLX_ERR_PROTO;
    }
    if (match->revision && !entry->mirror) {
        return PLX_ERR_PROTO;
    }
    sub = calloc(1u, sizeof(*sub) + (entry->mirror ? sizeof(plx_filter_t) : 0u));
    if (!sub) {
        return PLX_ERR_NOMEM;
    }
    sub->registration = watch->registration;
    sub->topic_entry = entry;
    sub->cursor = match->cursor;
    if (entry->mirror) {
        sub->filter->revision = match->revision;
    }
    sub->next = watch->next;
    watch->next = sub;
    watch->registration->matches++;
    return PLX_OK;
}

/* Membership is append-only until unsubscribe. A reply is a page of
 * concrete topic descriptors, never a copy of the publisher payload. */
static int plx_refresh_watch(plx_shm_state_t *state, plx_subscription_t *watch)
{
    plxd_set_request_t request = {.op = PLXD_SUB_LIST, .slot = watch->registration->set_slot,
                                  .index = PLXD_WATCH_INDEX(state->connection_id)};
    plxd_set_reply_t reply;
    plxd_match_t match;
    size_t off;
    int result;

    do {
        request.id = watch->registration->matches;
        result = plx_set_control(state, &request, &reply);
        if (result != PLX_OK) {
            return result;
        }
        if (reply.len % sizeof(match)) {
            return PLX_ERR_PROTO;
        }
        for (off = 0u; off < reply.len; off += sizeof(match)) {
            memcpy(&match, reply.data + off, sizeof(match));
            result = plx_add_match(state, watch, &match);
            if (result != PLX_OK) {
                return result;
            }
        }
    } while (reply.len == PLXD_MATCH_BATCH * sizeof(match));
    watch->registration->watch_revision = reply.revision;
    return PLX_OK;
}

/* One logical watch may exceed the number of explicit subscription IDs.
 * Rotate over concrete bindings, including batches larger than 32. */
/* Drain only changed groups. Clear before reading, so concurrent commits
 * leave the bit set. Rotate within large groups, including overlapping
 * patterns. Revisit after delivery to catch a SET and PUB on the same name. */
static int plx_scan_groups(plx_shm_state_t *state, plx_meta_t *bell, uint32_t *handled,
                           bool *contended)
{
    unsigned left = PLX_GROUPS;
    while (left && *handled < PLX_POLL_BATCH && !state->stop_requested) {
        unsigned g = state->next_group;
        unsigned skip = 64u - g % 64u;
        _Atomic uint64_t *word = plx_dirty_word(bell, g / 64u);
        uint64_t bit = UINT64_C(1) << (g % 64u);
        if (!atomic_load(word)) {
            if (skip > left) {
                skip = left;
            }
            left -= skip;
            state->next_group = (g + skip) % PLX_GROUPS;
            continue;
        }
        --left;
        state->next_group = (g + 1u) % PLX_GROUPS;
        if (!(atomic_load(word) & bit) || !(atomic_fetch_and(word, ~bit) & bit)) {
            continue;
        }
        plx_subscription_t *first = state->groups[g], *sub = first;
        while (sub) {
            bool received = false;
            int rc = plx_shm_receive(state, sub, &received, contended);
            if (rc || received || *contended) {
                atomic_fetch_or(word, bit);
            }
            if (rc) {
                return rc;
            }
            sub = sub->in_group;
            state->groups[g] = sub;
            if ((received && ++*handled == PLX_POLL_BATCH) || state->stop_requested || sub == first) {
                break;
            }
        }
    }
    return PLX_OK;
}

static int plx_shm_scan(plx_ctx_t *plx, uint32_t *handled, bool *contended)
{
    plx_subscription_t *sub;
    size_t count = 0u, start, i;
    bool received = false;
    int result;

    plx_shm_state_t *state = &plx->shm;
    if (!plx->subscriptions) {
        return PLX_OK;
    }
    plx_meta_t *notify = &state->meta[PLXD_WATCH_INDEX(state->connection_id)];
    uint64_t revision = atomic_load(&notify->watch_revision);
    *contended = false;
    if (state->indexed && revision == state->indexed_revision) {
        /* Recover if a writer died between committing ctrl and notifying. */
        if (plx_now_ns() >= state->rescan_at) {
            for (unsigned w = 0; w < PLX_DIRTY_WORDS; ++w) {
                atomic_store(plx_dirty_word(notify, w), UINT64_MAX);
            }
            state->rescan_at = plx_now_ns() + 250000000u;
        }
        return plx_scan_groups(state, notify, handled, contended);
    }
    state->indexed = false;
    for (sub = plx->subscriptions; sub; sub = sub->next) {
        if (!sub->topic_entry) {
            plx_meta_t *bell = &plx->shm.meta[PLXD_WATCH_INDEX(plx->shm.connection_id)];
            if (sub->registration->watch_revision != atomic_load(&bell->watch_revision)) {
                result = plx_refresh_watch(&plx->shm, sub);
                if (result != PLX_OK) {
                    return result;
                }
                /* A rescan during waiter enrollment must rebuild its wait set. */
                *contended = true;
            }
        }
        count++;
    }
    if (!count) {
        return PLX_OK;
    }
    if (count > 128u) {
        if (!state->groups) {
            state->groups = calloc(PLX_GROUPS, sizeof(*state->groups));
        }
        if (state->groups) {
            memset(state->groups, 0, PLX_GROUPS * sizeof(*state->groups));
            atomic_store(&notify->indexed, 1u);
            for (sub = plx->subscriptions; sub; sub = sub->next) {
                if (sub->topic_entry) {
                    unsigned g = (unsigned)(sub->topic_entry->meta - state->meta) / 64u;
                    plx_subscription_t *head = state->groups[g];
                    sub->in_group = head ? head->in_group : sub;
                    if (head) {
                        head->in_group = sub;
                    }
                    state->groups[g] = sub;
                    atomic_fetch_or(plx_dirty_word(notify, g / 64u), UINT64_C(1) << (g % 64u));
                }
            }
            state->indexed_revision = revision;
            state->indexed = true;
            state->rescan_at = plx_now_ns() + 250000000u;
            return plx_scan_groups(state, notify, handled, contended);
        }
    }
    atomic_store(&notify->indexed, 0u);
    start = plx->poll_start % count;
    sub = plx->subscriptions;
    for (i = 0u; i < start; i++) {
        sub = sub->next;
    }
    for (i = 0u; i < count && *handled < PLX_POLL_BATCH && !state->stop_requested; i++) {
        if (sub->topic_entry) {
            result = plx_shm_receive(&plx->shm, sub, &received, contended);
            if (result != PLX_OK) {
                return result;
            }
            if (received) {
                (*handled)++;
            }
        }
        sub = sub->next ? sub->next : plx->subscriptions;
    }
    plx->poll_start = (start + i) % count;
    return PLX_OK;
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
 * 功能：设置共享内存后端的初始描述符和等待能力，不分配资源。
 * 入参 plx：已清零的上下文，不得为空。
 * 返回值：无。
 */
void plx_backend_init(plx_ctx_t *plx)
{
    plx_shm_state_t *state = &plx->shm;

    state->control_fd = -1;
    state->waitv_supported = true;
}

static void plx_unmap_entry(plx_shm_state_t *state, plx_shm_topic_t *entry)
{
    if (plx_is_large(entry)) {
        (void)munmap(entry->large->base, (size_t)entry->requested_size * PLX_SHM_SLOT_COUNT);
        (void)close(entry->large->fd);
    }
    plx_release_mapping(state, entry->packed ? entry->page : NULL, entry->ring,
                        entry->packed ? 0u : entry->region_size);
    free(entry);
}

/* A released directory row may already have a new generation. Use only
 * private mapping fields when dropping old entries. */
static void plx_release_topics(plx_shm_state_t *state, bool close_all)
{
    for (size_t i = 0; i < state->bucket_count; i++) {
        plx_shm_topic_t *entry = state->buckets[i];
        if (!entry || entry == &plx_removed) {
            continue;
        }
        if (!close_all && (entry->explicit_init || entry->watched)) {
            entry->watched = false;
            continue;
        }
        if (state->last_topic == entry) {
            state->last_topic = NULL;
        }
        state->buckets[i] = &plx_removed;
        state->topic_count--;
        plx_unmap_entry(state, entry);
    }
    if (!state->topic_count) {
        free(state->buckets);
        state->buckets = NULL;
        state->occupied = state->bucket_count = 0u;
    }
}

/* No reader can be inside a callback during unsubscribe. A later watch
 * page can map the same name again if that binding was not fetched yet. */
void plx_backend_prune(plx_ctx_t *plx)
{
    for (plx_subscription_t *sub = plx->subscriptions; sub; sub = sub->next) {
        if (sub->topic_entry) {
            sub->topic_entry->watched = true;
        }
    }
    plx_release_topics(&plx->shm, false);
}

void plx_backend_destroy(plx_ctx_t *plx)
{
    plx_shm_state_t *state = &plx->shm;
    plx_release_topics(state, true);
    free(state->groups);
    free(state->pages);
    state->pages = NULL;
    plx_shm_control_close(state);
    if (state->meta != NULL) {
        (void)munmap(state->meta, PLXD_META_BYTES);
        state->meta = NULL;
    }
}

/* Only initialization can wait for discovery. A missing owner must never
 * prevent a local subscription. Heartbeats keep advertising it afterwards.
 * Read the owner boot and PUB watermark from a single acknowledged view. */
static void plx_wait_filter(plx_meta_t *meta, plx_subscription_t *subscription, uint64_t start)
{
    plx_receipt_t *receipt = plx_receipt(meta);
    uint64_t until = start + (uint64_t)meta->discovery_ms * 1000000u;
    struct timespec deadline = {(time_t)(until / 1000000000u), (long)(until % 1000000000u)};
    uint32_t ack;
    long rv;

    for (;;) {
        ack = atomic_load(&receipt->ack);
        if (plx_filter_ready(receipt, ack, subscription)) {
            break;
        }
        rv = syscall(SYS_futex, &receipt->ack, FUTEX_WAIT_BITSET, ack,
                     &deadline, NULL, FUTEX_BITSET_MATCH_ANY);
        if (rv < 0 && errno != EAGAIN && errno != EINTR) {
            break;
        }
    }
}

/* 自动和显式初始化共用首次路由发现，缓存命中后不再等待。 */
static int plx_map_writer(plx_shm_state_t *state, const char *topic, size_t size,
                          uint32_t operation)
{
    int rc = plx_shm_map_topic(state, topic, size, NULL, operation);
    if (rc == PLX_OK && !state->importer) {
        plx_shm_topic_t *entry = state->last_topic;
        if (!entry->ring->mirror && entry->meta->discovery_ms) {
            plx_wait_filter(entry->meta, NULL, plx_now_ns());
        }
    }
    return rc;
}

/* 由订阅映射转为发布引用时也需要区分自动定长和显式容量。 */
static int plx_pin_writer(plx_shm_state_t *state, plx_shm_topic_t *entry,
                          size_t size, uint32_t operation)
{
    plxd_init_response_t response;
    int fds[3] = {-1, -1, -1};
    int rc = plx_shm_request_topic(state, plx_entry_name(entry), size, operation, &response, fds);
    for (unsigned i = 0u; i < 3u; i++) {
        if (fds[i] >= 0) {
            (void)close(fds[i]);
        }
    }
    entry->explicit_init = rc == PLX_OK;
    if (entry->explicit_init && !entry->ring->mirror && entry->meta->discovery_ms) {
        plx_wait_filter(entry->meta, NULL, plx_now_ns());
    }
    return rc;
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
    plx_shm_state_t *state = &plx->shm;
    plx_shm_topic_t *entry = NULL;
    bool ready = false;
    int result = PLX_OK;

    if (state->invalid) {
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
        } else if (!entry->explicit_init) {
            result = plx_pin_writer(state, entry, max_size, PLXD_OP_INIT_TOPIC);
        }
        goto out;
    }
    result = plx_map_writer(state, topic, max_size, PLXD_OP_INIT_TOPIC);

out:
    return result;
}

/* 缓存命中后只访问共享内存。仅订阅获得的映射需要先固定发布引用，
 * 退订后仍能继续写。未映射的名称交给 daemon 在一次请求内查找或创建。 */
static int plx_lookup_write(plx_ctx_t *plx, const char *topic, size_t len,
                            plx_shm_topic_t **out)
{
    plx_shm_state_t *state = &plx->shm;
    if (state->invalid) {
        return PLX_ERR_PROTO;
    }
    plx_shm_topic_t *entry = plx_shm_find_topic(state, topic);
    if (!entry) {
        if (len > PLX_MAX_PAYLOAD) {
            return PLX_ERR_LIMIT;
        }
        int rc = plx_map_writer(state, topic, len, PLXD_OP_ENSURE_TOPIC);
        if (rc != PLX_OK) {
            return rc;
        }
        entry = state->last_topic;
    } else if (!entry->explicit_init) {
        if (entry->ring->mirror || (len > entry->ring->payload_capacity &&
            (!plx_is_large(entry) || len > entry->requested_size))) {
            return PLX_ERR_INVAL;
        }
        int rc = plx_is_large(entry) ?
                 plx_pin_writer(state, entry, entry->requested_size, PLXD_OP_INIT_TOPIC) :
                 plx_pin_writer(state, entry, len, PLXD_OP_ENSURE_TOPIC);
        if (rc != PLX_OK) {
            return rc;
        }
    }
    if (!plx_length_matches(atomic_load(&entry->meta->fixed_length), len)) {
        return PLX_ERR_INVAL;
    }
    *out = entry;
    return PLX_OK;
}

/*
 * 功能：向 daemon 分配的 4 槽 SeqLock ring 发布最新样本。
 * 入参 plx：上下文，不得为空。
 * 入参 topic：已初始化的 topic 字符串。
 * 入参 data：payload 地址，len 为 0 时允许为空。
 * 入参 len：payload 字节长度，受当前模式限制。
 * 返回值：PLX_OK 表示成功；PLX_ERR_BUSY 表示槽位忙；其余为 PLX_ERR_* 错误码。
 */
int plx_backend_pub(plx_ctx_t *plx, const char *topic, const void *data,
                    size_t len)
{
    plx_shm_topic_t *entry = NULL;
    int rc = plx_lookup_write(plx, topic, len, &entry);
    return rc == PLX_OK ? plx_backend_publish_entry(plx, entry, data, len) : rc;
}

int plx_backend_publish_entry(plx_ctx_t *plx, plx_shm_topic_t *entry, const void *data, size_t len)
{
    plx_shm_state_t *state = &plx->shm;
    plx_shm_ring_t *ring = NULL;
    plx_shm_slot_t *slot = NULL;
    uint32_t owner_token = 0u;
    uint32_t slot_idx = 0u;
    uint64_t my_version = 0u;
    bool ready = false;
    bool state_ok = false;
    bool acquired = false;
    int result = PLX_OK;

    ready = plx_shm_topic_ready(entry);
    if (!ready) {
        result = PLX_ERR_NOTFOUND;
        goto out;
    }
    state_ok = plx_shm_state_ok(state);
    if (!state_ok || !state->connection_known) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    ring = entry->ring;
    if ((ring->mirror && !state->importer) ||
        (len > ring->payload_capacity && (!plx_is_large(entry) || len > entry->requested_size))) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    owner_token = state->connection_id + 1u;

    /* Step 1: 独占一个非 active 的空闲槽（最多 3 个候选）。 */
    acquired = plx_shm_acquire_slot(entry, owner_token, &slot_idx);
    if (!acquired) {
        (void)atomic_fetch_add_explicit(&entry->ring->busy, 1u, memory_order_relaxed);
        result = PLX_ERR_BUSY;
        goto out;
    }
    PLX_TEST_HOOK(PLX_TEST_STAGE_RESERVED, (uint64_t)slot_idx);
    slot = plx_slot(ring, slot_idx);

    /* A reader only accepts an even sequence. A failed or killed writer
     * leaves the slot odd until a later writer finishes a new version. */
    atomic_store_explicit(&slot->seq, 1u, memory_order_release);
    PLX_TEST_HOOK(PLX_TEST_STAGE_CLAIMED, (uint64_t)slot_idx);
    atomic_thread_fence(memory_order_release);
    /* Stop at the representable limit, even if a publisher is suspended. */
    my_version = atomic_load_explicit(&ring->pub_seq, memory_order_relaxed);
    do {
        if (my_version >= PLX_TB_VERSION_MAX) {
            atomic_store_explicit(&ring->owner[slot_idx], 0u, memory_order_release);
            result = PLX_ERR_LIMIT;
            goto out;
        }
    } while (!atomic_compare_exchange_weak_explicit(&ring->pub_seq, &my_version,
                my_version + 1u, memory_order_acq_rel, memory_order_relaxed));
    my_version++;
    if (len > PLX_MAX_PAYLOAD) {
        /* Each mapping remembers only extents it reserved successfully.
         * The backing file never shrinks during a topic generation. */
        size_t used = entry->large->reserved[slot_idx];
        if (len > used) {
            if (posix_fallocate(entry->large->fd, (off_t)slot_idx * entry->requested_size + used,
                                len - used) != 0) {
                atomic_store_explicit(&ring->owner[slot_idx], 0u, memory_order_release);
                result = PLX_ERR_NOMEM;
                goto out;
            }
            entry->large->reserved[slot_idx] = len;
        }
        memcpy(entry->large->base + (size_t)slot_idx * entry->requested_size, data, len);
    } else if (ring->payload_capacity <= 8u) {
        uint64_t value = 0u;
        if (len) {
            memcpy(&value, data, len);
        }
        atomic_store_explicit(&slot->inline_data, value, memory_order_relaxed);
    } else {
        plx_shm_copy_to_slot(slot, data, len);
    }
    atomic_store_explicit(&slot->stamp_ns, plx_now_ns(), memory_order_relaxed);
    if (ring->mirror) {
        plx_origin_t *src = &plx_extension(entry->meta)->origin[slot_idx];
        atomic_store_explicit(&src->age_ns, state->age_ns, memory_order_relaxed);
        atomic_store_explicit(&src->boot, state->source_boot, memory_order_relaxed);
        atomic_store_explicit(&src->version, state->source_version, memory_order_relaxed);
    }
    if (ring->payload_capacity <= 8u) {
        atomic_store_explicit(&ring->tiny.lengths[slot_idx], (uint8_t)len, memory_order_relaxed);
    } else {
        atomic_store_explicit(&ring->lengths[slot_idx], (uint32_t)len, memory_order_relaxed);
    }
    atomic_store_explicit(&slot->seq, my_version << 1u, memory_order_release);
    PLX_TEST_HOOK(PLX_TEST_STAGE_SLOT_COMMITTED, my_version);

    /* Publish the version/index pair before releasing ownership. */
    plx_shm_advance(ring, slot_idx, my_version);
    atomic_store_explicit(&ring->owner[slot_idx], 0u, memory_order_release);
    PLX_TEST_HOOK(PLX_TEST_STAGE_COMMITTED, my_version);

    /* Step 4: 记录发布次数，再触发门铃直唤。 */
    (void)atomic_fetch_add_explicit(&entry->ring->publish_count, 1u, memory_order_release);
    plx_notify_commit(state, entry);

out:
    return result;
}

/*
 * 功能：为订阅绑定 topic 并初始化进程本地读游标。
 * 入参 plx：上下文，不得为空。
 * 入参 subscription：公共订阅节点，不得为空。
 * 返回值：PLX_OK 表示成功；其余为 PLX_ERR_* 错误码。
 */
int plx_backend_subscribe(plx_ctx_t *plx, plx_subscription_t *subscription, const char *pattern)
{
    plx_shm_state_t *state = &plx->shm;
    plx_shm_topic_t *topic_entry = NULL;
    plxd_set_request_t request = {0};
    plxd_set_reply_t reply;
    plx_shm_ring_t *ring = NULL;
    const plx_shm_slot_t *slot = NULL;
    uint64_t ctrl = 0u;
    uint64_t seq = 0u;
    uint64_t version = 0u;
    uint32_t retry = 0u;
    bool ready = false;
    bool state_ok = false;
    int result = PLX_OK;

    state->indexed = false;
    /* An unmapped exact name uses the same discovery path as a wildcard.
     * Only the publisher needs to know the size of a future topic. */
    if (!strchr(pattern, '*')) {
        topic_entry = plx_shm_find_topic(state, pattern);
    }
    if (!topic_entry) {
        plx_subscription_t *sub;
        uint64_t start = plx_now_ns();

        if (state->invalid) {
            return PLX_ERR_PROTO;
        }
        subscription->registration->set_slot = UINT32_MAX;
        result = plx_shm_map_topic(state, pattern, 0u, subscription, PLXD_OP_WATCH);
        if (result == PLX_OK) {
            result = plx_refresh_watch(state, subscription);
        }
        if (result != PLX_OK) {
            if (subscription->registration->set_slot != UINT32_MAX) {
                (void)plx_backend_unsubscribe(plx, subscription);
            }
            return result;
        }
        /* Share one discovery deadline across all mirror registrations. */
        for (sub = subscription->next; sub; sub = sub->next) {
            if (sub->topic_entry->mirror && sub->filter->revision) {
                plx_wait_filter(sub->topic_entry->meta, sub, start);
            }
        }
        return PLX_OK;
    }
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
    ring = topic_entry->ring;
    /* 新订阅只跳过已经发布的样本，不跳过仅预留了版本号的写入。 */
    for (retry = 0u; retry < PLX_SHM_READ_RETRIES; retry++) {
        ctrl = atomic_load_explicit(&ring->ctrl, memory_order_acquire);
        slot = plx_slot(ring, PLX_TB_ACTIVE(ctrl));
        seq = atomic_load_explicit(&slot->seq, memory_order_acquire);
        if ((seq & 1u) == 0u) {
            version = seq >> 1u;
            if (plx_shm_active_unchanged(ring, slot, ctrl, seq)) {
                subscription->topic_entry = topic_entry;
                subscription->cursor = version;
                request.op = PLXD_SUB_ADD;
                request.index = (uint32_t)(topic_entry->meta - state->meta);
                result = plx_set_control(state, &request, &reply);
                if (result == PLX_OK) {
                    subscription->registration->set_slot = (uint32_t)reply.id;
                    if (reply.revision) {
                        subscription->filter->revision = reply.revision;
                        plx_wait_filter(topic_entry->meta, subscription, plx_now_ns());
                    }
                }
                goto out;
            }
        }
        PLX_CPU_PAUSE();
    }
    result = PLX_ERR_BUSY;

out:
    return result;
}

/* 最后一个本机订阅退出时撤销该连接的兴趣位。断连由 daemon 清理。 */
int plx_backend_unsubscribe(plx_ctx_t *plx, plx_subscription_t *subscription)
{
    plxd_set_request_t request = {0};
    plxd_set_reply_t reply;

    plx->shm.indexed = false;
    request.op = PLXD_SUB_REMOVE;
    request.index = !subscription->topic_entry ? PLXD_WATCH_INDEX(plx->shm.connection_id) :
                    (uint32_t)(subscription->topic_entry->meta - plx->shm.meta);
    request.slot = subscription->registration->set_slot;
    return plx_set_control(&plx->shm, &request, &reply);
}

plx_shm_topic_t *plx_backend_bind(plx_ctx_t *plx, const char *topic)
{
    return plx_shm_find_topic(&plx->shm, topic);
}

/* The active version is committed. A reserved pub_seq may never publish. */
/* Only the daemon's private client can release the last two references.
 * A successful reply means the old shared region can already be reused. */
bool plx_backend_release_route(plx_ctx_t *plx, plx_shm_topic_t *entry, uint64_t idle)
{
    plxd_set_request_t request = {.op = PLXD_ROUTE_RELEASE, .id = idle};
    plxd_set_reply_t reply;

    request.index = (uint32_t)(entry->meta - plx->shm.meta);
    if (!plx->shm.importer || plx_set_control(&plx->shm, &request, &reply) != PLX_OK) {
        return false;
    }
    entry->explicit_init = false;
    plx_backend_prune(plx);
    return true;
}

unsigned plx_backend_index(plx_ctx_t *plx, plx_shm_topic_t *entry)
{
    return (unsigned)(entry->meta - plx->shm.meta);
}

uint64_t plx_backend_committed(plx_shm_topic_t *entry)
{
    return plx_shm_topic_ready(entry) ? PLX_TB_VERSION(atomic_load(&entry->ring->ctrl)) : 0u;
}

/* 网络工作线程读取本地订阅集合，不包含单纯的 topic_init。 */
bool plx_backend_interested(plx_ctx_t *plx, plx_shm_topic_t *entry)
{
    size_t i = 0u;
    bool interested = false;

    if (!plx->shm.invalid && plx_shm_topic_ready(entry)) {
        for (uint64_t used = atomic_load(&entry->meta->segments); used; used &= used - 1u) {
            i = __builtin_ctzll(used);
            if (atomic_load(&plx_segment(entry->meta, i)->subscribers)) {
                interested = true;
                break;
            }
        }
    }
    return interested;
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
    plx_shm_state_t *state = &plx->shm;
    plx_shm_topic_t *entry = NULL;
    plx_meta_t *ring = NULL;
    bool state_ok = false;
    bool ready = false;
    int result = PLX_OK;

    state_ok = plx_shm_state_ok(state);
    if (!state_ok) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    result = plx_lookup_read(plx, topic, &entry);
    if (result != PLX_OK) {
        goto out;
    }
    ready = plx_shm_topic_ready(entry);
    if (!ready) {
        result = PLX_ERR_NOTFOUND;
        goto out;
    }
    ring = entry->meta;
    stats->waiters = plx_shm_waiter_total(ring);
    stats->publishes = atomic_load_explicit(&entry->ring->publish_count,
                                            memory_order_acquire);
    stats->wakes = atomic_load_explicit(&ring->wake_calls,
                                        memory_order_acquire);
    stats->notifications = stats->wakes;

out:
    return result;
}

enum plx_poll_result {
    PLX_POLL_TIMEOUT = 0,
    PLX_POLL_DELIVERED = 1,
    PLX_POLL_RETRY = 2
};

/* 等待按 topic 去重；同一上下文在一个 topic 上只有一个等待位。 */
static size_t plx_shm_collect_wait_rings(const plx_ctx_t *plx,
                                         plx_meta_t **rings)
{
    const plx_subscription_t *subscription = NULL;
    plx_meta_t *ring = NULL;
    size_t count = 0u;
    size_t index = 0u;

    for (subscription = plx->subscriptions; subscription != NULL;
         subscription = subscription->next) {
        ring = !subscription->topic_entry ? &plx->shm.meta[PLXD_WATCH_INDEX(plx->shm.connection_id)] :
               subscription->topic_entry->meta;
        for (index = 0u; index < count; index++) {
            if (rings[index] == ring) {
                break;
            }
        }
        if (index == count) {
            if (count == FUTEX_WAITV_MAX) {
                return count + 1u;
            }
            rings[count++] = ring;
        }
    }
    return count;
}

/* 单 topic 和兼容等待用相对时间；waitv 用同一个绝对截止点。 */
static int plx_shm_wait_on_bells(plx_shm_state_t *state, plx_meta_t **rings,
                                 const uint32_t *values, size_t count, bool overflow,
                                 const struct timespec *deadline,
                                 const struct timespec *remaining)
{
    const struct timespec fallback_slice = { .tv_sec = 0, .tv_nsec = PLX_SHM_FALLBACK_NS };
    const struct timespec *relative = remaining;
    struct futex_waitv waits[FUTEX_WAITV_MAX];
    struct timespec slice;
    size_t index = 0u;
    long rv = 0;
    int wait_error = 0;
    int result = PLX_POLL_RETRY;

    if (count > 1u && state->waitv_supported) {
        /* Keep direct wakeups for the first vector. Periodically rescan
         * every binding when the group exceeds the kernel wait limit. */
        if (overflow && (!remaining || remaining->tv_sec ||
                         remaining->tv_nsec > fallback_slice.tv_nsec)) {
            if (plx_shm_deadline(PLX_SHM_FALLBACK_NS / 1000000L, &slice) != PLX_OK) {
                return PLX_ERR_IO;
            }
            deadline = &slice;
        }
        for (index = 0u; index < count; index++) {
            waits[index].val = values[index];
            waits[index].uaddr = (uint64_t)(uintptr_t)&rings[index]->doorbell;
            waits[index].flags = FUTEX_32;
            waits[index].__reserved = 0u;
        }
        rv = syscall(SYS_futex_waitv, waits, (unsigned int)count, 0u,
                     deadline, CLOCK_MONOTONIC);
        wait_error = (rv < 0) ? errno : 0;
        if (wait_error == ENOSYS || wait_error == EINVAL) {
            state->waitv_supported = false;
            goto out;
        }
    } else {
        /* 旧内核只等首 topic；短超时后重扫全部 topic。 */
        if (count > 1u && (relative == NULL || relative->tv_sec > 0 ||
                           relative->tv_nsec > fallback_slice.tv_nsec)) {
            relative = &fallback_slice;
        }
        rv = syscall(SYS_futex, (uint32_t *)(void *)&rings[0]->doorbell,
                     FUTEX_WAIT, values[0], relative, NULL, 0);
        wait_error = (rv < 0) ? errno : 0;
    }
    /* Even on timeout do a final scan for members outside the vector.
     * wait_once checks the original deadline before sleeping again. */
    if (wait_error != 0 && wait_error != EAGAIN && wait_error != EINTR && wait_error != ETIMEDOUT) {
        result = PLX_ERR_IO;
    }

out:
    return result;
}

/* 一次等待尝试拥有全部登记。登记、采样门铃、复扫的顺序不可调换。 */
static int plx_shm_wait_once(plx_ctx_t *plx, plx_shm_state_t *state,
                             const struct timespec *deadline)
{
    plx_meta_t *rings[FUTEX_WAITV_MAX];
    uint32_t values[FUTEX_WAITV_MAX];
    struct timespec remaining;
    size_t count = plx_shm_collect_wait_rings(plx, rings);
    bool overflow = count > FUTEX_WAITV_MAX;
    size_t index = 0u;
    uint32_t handled = 0u;
    bool contended = false;
    bool expired = false;
    int result = PLX_POLL_TIMEOUT;

    if (overflow) {
        count = FUTEX_WAITV_MAX;
    }
    if (count == 0u) {
        goto out;
    }
    for (index = 0u; index < count; index++) {
        plx_shm_waiter_enter(state, rings[index]);
    }
    for (index = 0u; index < count; index++) {
        values[index] = atomic_load_explicit(&rings[index]->doorbell, memory_order_seq_cst);
    }
    result = plx_shm_scan(plx, &handled, &contended);
    if (result != PLX_OK) {
        goto leave_wait;
    }
    if (handled > 0u) {
        result = PLX_POLL_DELIVERED;
        goto leave_wait;
    }
    if (deadline != NULL) {
        memset(&remaining, 0, sizeof(remaining));
        result = plx_shm_remaining(deadline, &remaining, &expired);
        if (result != PLX_OK || expired) {
            goto leave_wait;
        }
    }
    /* 门铃可能已更新，快照争用时不能把未读到数据当作没有数据。 */
    if (contended) {
        result = PLX_POLL_RETRY;
        goto leave_wait;
    }
    PLX_TEST_HOOK(PLX_TEST_STAGE_PRE_WAIT, 0u);
    result = plx_shm_wait_on_bells(state, rings, values, count, overflow, deadline,
                                  deadline != NULL ? &remaining : NULL);

leave_wait:
    if (state->invalid) {
        return result;
    }
    for (index = 0u; index < count; index++) {
        plx_shm_waiter_leave(state, rings[index]);
    }
out:
    return result;
}

/*
 * 功能：等待门铃 futex 或读取共享 ring，并在调用线程同步执行回调。
 * 入参 plx：有效上下文，订阅非空。
 * 入参 timeout_ms：正数超时毫秒，0 非阻塞，-1 持续等待。
 * 返回值：处理至少一条返回 1，超时 0，协议或系统错误为负数。
 */
int plx_backend_poll(plx_ctx_t *plx, int timeout_ms)
{
    struct timespec deadline;
    const struct timespec *wait_deadline = NULL;
    int guard_expected = PLX_IDLE;
    int result;

    /* 先取得调度权，再检查订阅，避免与另一轮扫描同时读取订阅链。 */
    if (!atomic_compare_exchange_strong_explicit(&plx->poll_guard, &guard_expected,
            PLX_POLLING, memory_order_acq_rel, memory_order_acquire)) {
        return PLX_ERR_BUSY;
    }
    if (!plx->subscriptions) {
        result = PLX_ERR_INVAL;
        goto release_guard;
    }
    if (timeout_ms > 0) {
        memset(&deadline, 0, sizeof(deadline));
        result = plx_shm_deadline(timeout_ms, &deadline);
        if (result != PLX_OK) {
            goto release_guard;
        }
        wait_deadline = &deadline;
    }
    result = plx_backend_dispatch(plx, wait_deadline, timeout_ms != 0);

release_guard:
    atomic_store_explicit(&plx->poll_guard, PLX_IDLE, memory_order_release);
    return result;
}

/* 调用者持有上下文调度权。两种入口复用同一组门铃和丢唤醒保护。 */
int plx_backend_dispatch(plx_ctx_t *plx, const struct timespec *deadline, bool wait)
{
    uint32_t handled = 0u;
    bool contended = false;
    int result;

    do {
        if (!plx_shm_state_ok(&plx->shm)) {
            return PLX_ERR_PROTO;
        }
        result = plx_shm_scan(plx, &handled, &contended);
        if (result != PLX_OK) {
            return result;
        }
        if (handled) {
            return PLX_POLL_DELIVERED;
        }
        if (!wait) {
            return PLX_POLL_TIMEOUT;
        }
        result = plx_shm_wait_once(plx, &plx->shm, deadline);
    } while (result == PLX_POLL_RETRY);
    return result;
}
