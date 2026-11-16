/*
 * 文件：backend_epoll.c
 * 功能：AF_UNIX 数据报、目录发现缓存和 epoll 事件后端。
 * 历史：2026-11-12 从公共层完整迁入 socket 数据面。
 */
#define _GNU_SOURCE
#include "internal.h"

#if PLX_BACKEND == PLX_BACKEND_EPOLL

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/inotify.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>

#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif

#define PLX_CACHE_INITIAL_SLOTS 8u

struct plx_endpoint_list_s {
    struct sockaddr_un *items;
    size_t count;
    size_t capacity;
};

struct plx_cache_slot_s {
    char dir[160];
    struct stat info;
    struct plx_endpoint_list_s list;
    int watch_fd;
    bool valid;
    bool watch_active;
    uint64_t last_used;
};

typedef struct plx_epoll_state_s {
    int epoll_fd;
    int fd;
    char endpoint[112];
    bool runtime_ready;
    int inotify_fd;
    struct plx_cache_slot_s *cache_slots;
    size_t cache_capacity;
    uint64_t cache_clock;
} plx_epoll_state_t;

static int plx_epoll_unsubscribe(plx_ctx_t *plx);

/* 创建并校验当前 UID 私有的运行时根目录。 */
static int plx_prepare_runtime_dir(char *path, size_t path_size)
{
    int written = snprintf(path, path_size, "/tmp/plx-%lu",
                           (unsigned long)getuid());
    struct stat info;
    int rv = 0;
    int result = PLX_OK;

    (void)memset(&info, 0, sizeof(info)); /* 返回值仅为目标地址，无需处理。 */
    if (written < 0 || (size_t)written >= path_size) {
        result = PLX_ERR_IO;
        goto out;
    }

    rv = mkdir(path, 0700);
    if (rv == 0) {
        goto out;
    }
    if (errno != EEXIST) {
        result = PLX_ERR_IO;
        goto out;
    }

    rv = lstat(path, &info);
    if (rv < 0) {
        result = PLX_ERR_IO;
        goto out;
    }
    if (!S_ISDIR(info.st_mode) || info.st_uid != getuid() ||
        (info.st_mode & 077) != 0) {
        result = PLX_ERR_IO;
    }

out:
    return result;
}

/* 由 topic 直接构造目录路径，不触碰文件系统，供发布热路径使用。 */
static int plx_build_topic_path(const char *topic, char *path, size_t path_size)
{
    int written = 0;
    int result = PLX_OK;

    written = snprintf(path, path_size, "/tmp/plx-%lu/%016" PRIx64,
                       (unsigned long)getuid(), plx_internal_topic_hash(topic));
    if (written < 0 || (size_t)written >= path_size) {
        result = PLX_ERR_IO;
        goto out;
    }

out:
    return result;
}

/*
 * 功能：构造并校验 topic 目录；create=false 时只探测，不创建目录。
 * 入参 topic：已通过长度校验的 topic。
 * 入参 path：输出的 topic 目录路径缓冲区。
 * 入参 path_size：路径缓冲区容量。
 * 入参 create：true 创建目录，false 仅探测。
 * 入参 runtime_ready：运行时根目录校验标记，非空时用于跨调用复用校验结果。
 * 入参 dir_info：目录元数据快照输出，可为空。
 * 入参 dir_exists：目录是否存在输出，可为空。
 * 返回值：成功返回 PLX_OK；路径或权限异常返回 PLX_ERR_IO。
 * 备注：运行时根目录在进程生命周期内身份稳定，首次校验成功后不再重复 lstat，
 *       把发布热路径上的目录探测从两次系统调用降到一次。
 */
static int plx_prepare_topic_dir(const char *topic, char *path,
                                 size_t path_size, bool create,
                                 bool *runtime_ready,
                                 struct stat *dir_info, bool *dir_exists)
{
    char runtime_dir[64];
    int written = 0;
    struct stat info;
    int rv = 0;
    int result = PLX_OK;
    bool exists = false;
    bool ready = false;
    bool created = false;

    (void)memset(runtime_dir, 0, sizeof(runtime_dir)); /* 返回值仅为目标地址，无需处理。 */
    (void)memset(&info, 0, sizeof(info)); /* 返回值仅为目标地址，无需处理。 */
    if (runtime_ready != NULL) {
        ready = *runtime_ready;
    }
    if (create) {
        result = plx_prepare_runtime_dir(runtime_dir, sizeof(runtime_dir));
        if (result != PLX_OK) {
            goto out;
        }
        ready = true;
    } else {
        written = snprintf(runtime_dir, sizeof(runtime_dir), "/tmp/plx-%lu",
                           (unsigned long)getuid());
        if (written < 0 || (size_t)written >= sizeof(runtime_dir)) {
            result = PLX_ERR_IO;
            goto out;
        }
        if (!ready) {
            rv = lstat(runtime_dir, &info);
            if (rv < 0) {
                if (errno == ENOENT) {
                    goto out;
                }
                result = PLX_ERR_IO;
                goto out;
            }
            if (!S_ISDIR(info.st_mode) || info.st_uid != getuid() ||
                (info.st_mode & 077) != 0) {
                result = PLX_ERR_IO;
                goto out;
            }
            ready = true;
        }
    }

    written = snprintf(path, path_size, "%s/%016" PRIx64, runtime_dir,
                       plx_internal_topic_hash(topic));
    if (written < 0 || (size_t)written >= path_size) {
        result = PLX_ERR_IO;
        goto out;
    }

    if (create) {
        rv = mkdir(path, 0700);
        if (rv == 0) {
            created = true;
        }
        if (rv < 0 && errno != EEXIST) {
            result = PLX_ERR_IO;
            goto out;
        }
    }
    (void)memset(&info, 0, sizeof(info)); /* 返回值仅为目标地址，无需处理。 */
    rv = lstat(path, &info);
    if (rv < 0) {
        if (!create && errno == ENOENT) {
            goto out;
        }
        result = PLX_ERR_IO;
        goto out;
    }
    if (!S_ISDIR(info.st_mode) || info.st_uid != getuid() ||
        (info.st_mode & 077) != 0) {
        result = PLX_ERR_IO;
        goto out;
    }
    exists = true;

out:
    if (result != PLX_OK && created) {
        (void)rmdir(path); /* 仅清理本次创建且仍为空的目录。 */
    }
    if (runtime_ready != NULL && ready) {
        *runtime_ready = true;
    }
    if (dir_exists != NULL) {
        *dir_exists = exists;
    }
    if (exists && dir_info != NULL) {
        *dir_info = info;
    }
    return result;
}

/* 按需创建数据报 socket，并恢复 FD_CLOEXEC 资源属性。 */
static int plx_ensure_socket(plx_ctx_t *plx)
{
    int fd = -1;
    int rv = 0;
    int result = PLX_OK;

    if (((plx_epoll_state_t *)plx->backend_state)->fd >= 0) {
        goto out;
    }

    fd = socket(AF_UNIX, SOCK_DGRAM, 0);
    if (fd < 0) {
        result = PLX_ERR_IO;
        goto out;
    }
    rv = fcntl(fd, F_SETFD, FD_CLOEXEC);
    if (rv < 0) {
        (void)close(fd); /* 设置失败，关闭尚未交给上下文持有的 socket。 */
        fd = -1;
        result = PLX_ERR_IO;
        goto out;
    }
    rv = fcntl(fd, F_SETFL, O_NONBLOCK);
    if (rv < 0) {
        (void)close(fd); /* 设置失败，关闭尚未交给上下文持有的 socket。 */
        fd = -1;
        result = PLX_ERR_IO;
        goto out;
    }
    ((plx_epoll_state_t *)plx->backend_state)->fd = fd;

out:
    return result;
}

/* 尽力移除后端兴趣、端点文件和空 topic 目录，并保留首个错误。 */
static int plx_release_subscription(plx_ctx_t *plx)
{
    char topic_dir[160];
    int result = PLX_OK;
    int rv = 0;

    (void)memset(topic_dir, 0, sizeof(topic_dir)); /* 返回值仅为目标地址，无需处理。 */
    result = plx_epoll_unsubscribe(plx);
    rv = unlink(((plx_epoll_state_t *)plx->backend_state)->endpoint);
    if (rv < 0 && errno != ENOENT) {
        result = PLX_ERR_IO;
    }

    rv = snprintf(topic_dir, sizeof(topic_dir), "/tmp/plx-%lu/%016" PRIx64,
                  (unsigned long)getuid(), plx_internal_topic_hash(plx->topic));
    if (rv < 0 || (size_t)rv >= sizeof(topic_dir)) {
        result = PLX_ERR_IO;
        goto out;
    }
    rv = rmdir(topic_dir);
    if (rv < 0 && errno != ENOENT && errno != ENOTEMPTY) {
        result = PLX_ERR_IO;
    }

out:
    return result;
}

/* 移除缓存槽对应的 inotify 监听；监听已失效时忽略错误。 */
static void plx_cache_watch_remove(plx_ctx_t *plx,
                                   struct plx_cache_slot_s *slot)
{
    int rv = 0;

    if (slot->watch_active && ((plx_epoll_state_t *)plx->backend_state)->inotify_fd >= 0) {
        rv = inotify_rm_watch(((plx_epoll_state_t *)plx->backend_state)->inotify_fd, slot->watch_fd);
        if (rv < 0 && errno != EINVAL && errno != EBADF) {
            /* 监听句柄通常已经随目录删除而失效，这里只需继续清理。 */
        }
    }
    slot->watch_fd = -1;
    slot->watch_active = false;
}

/* 释放单个缓存槽的端点列表，并移除目录监听。 */
static void plx_cache_slot_clear(plx_ctx_t *plx,
                                 struct plx_cache_slot_s *slot)
{
    plx_cache_watch_remove(plx, slot);
    free(slot->list.items);
    (void)memset(slot, 0, sizeof(*slot)); /* 返回值仅为目标地址，无需处理。 */
    slot->watch_fd = -1;
}

/* 释放全部端点缓存槽并关闭 inotify 句柄，使下一次发布重新扫描目录。 */
static void plx_cache_reset(plx_ctx_t *plx)
{
    size_t index = 0u;

    if (((plx_epoll_state_t *)plx->backend_state)->cache_slots != NULL) {
        for (index = 0u; index < ((plx_epoll_state_t *)plx->backend_state)->cache_capacity; index++) {
            plx_cache_slot_clear(plx, &((plx_epoll_state_t *)plx->backend_state)->cache_slots[index]);
        }
        free(((plx_epoll_state_t *)plx->backend_state)->cache_slots);
        ((plx_epoll_state_t *)plx->backend_state)->cache_slots = NULL;
    }
    ((plx_epoll_state_t *)plx->backend_state)->cache_capacity = 0u;
    ((plx_epoll_state_t *)plx->backend_state)->cache_clock = 0u;
    if (((plx_epoll_state_t *)plx->backend_state)->inotify_fd >= 0) {
        (void)close(((plx_epoll_state_t *)plx->backend_state)->inotify_fd); /* 关闭监听句柄会释放其全部 watch。 */
        ((plx_epoll_state_t *)plx->backend_state)->inotify_fd = -1;
    }
}

/* 判断目录元数据快照是否与缓存记录一致，一致时可跳过目录重扫。 */
static bool plx_cache_match(const struct stat *cached, const struct stat *current)
{
    return cached->st_dev == current->st_dev &&
           cached->st_ino == current->st_ino &&
           cached->st_size == current->st_size &&
           cached->st_mtim.tv_sec == current->st_mtim.tv_sec &&
           cached->st_mtim.tv_nsec == current->st_mtim.tv_nsec &&
           cached->st_ctim.tv_sec == current->st_ctim.tv_sec &&
           cached->st_ctim.tv_nsec == current->st_ctim.tv_nsec;
}

/* 创建非阻塞 inotify 句柄；失败时缓存仍可用，但后续需回退到目录元数据检查。 */
static int plx_cache_watch_init(plx_ctx_t *plx)
{
    int fd = -1;
    int result = PLX_OK;

    if (((plx_epoll_state_t *)plx->backend_state)->inotify_fd >= 0) {
        goto out;
    }
    fd = inotify_init1(IN_NONBLOCK | IN_CLOEXEC);
    if (fd < 0) {
        result = PLX_ERR_IO;
        goto out;
    }
    ((plx_epoll_state_t *)plx->backend_state)->inotify_fd = fd;

out:
    return result;
}

/* 为 topic 目录添加变更监听；监听失败只关闭该槽的 watch，不影响发布。 */
static void plx_cache_watch_add(plx_ctx_t *plx,
                                struct plx_cache_slot_s *slot,
                                const char *topic_dir)
{
    int watch_fd = -1;
    int result = PLX_OK;

    if (slot->watch_active) {
        goto out;
    }
    result = plx_cache_watch_init(plx);
    if (result != PLX_OK) {
        goto out;
    }
    watch_fd = inotify_add_watch(((plx_epoll_state_t *)plx->backend_state)->inotify_fd, topic_dir,
                                 IN_CREATE | IN_DELETE | IN_MOVED_FROM |
                                 IN_MOVED_TO | IN_ATTRIB | IN_DELETE_SELF |
                                 IN_MOVE_SELF);
    if (watch_fd < 0) {
        goto out;
    }
    slot->watch_fd = watch_fd;
    slot->watch_active = true;

out:
    return;
}

/* 清空全部缓存槽，用于 inotify 事件队列溢出等无法精确定位的异常。 */
static void plx_cache_invalidate_all(plx_ctx_t *plx)
{
    size_t index = 0u;

    for (index = 0u; index < ((plx_epoll_state_t *)plx->backend_state)->cache_capacity; index++) {
        plx_cache_slot_clear(plx, &((plx_epoll_state_t *)plx->backend_state)->cache_slots[index]);
    }
}

/*
 * 功能：读取 inotify 事件并清空受影响的缓存槽。
 * 入参 plx：持有缓存与监听句柄的上下文。
 * 入参 watched_fd：正在重建的槽位 watch；-1 表示不追踪单个槽。
 * 出参 watched_changed：正在重建的槽位收到变更时写回 true。
 * 返回值：至少一个事件导致缓存失效返回 true。
 * 备注：事件在扫描目录前读取一次、扫描后再读一次，避免扫描窗口内漏掉变化。
 */
static bool plx_cache_drain_events(plx_ctx_t *plx, int watched_fd,
                                   bool *watched_changed)
{
    union {
        char buffer[4096];
        struct inotify_event align;
    } events;
    const struct inotify_event *event = NULL;
    ssize_t length = 0;
    size_t offset = 0u;
    size_t index = 0u;
    bool changed = false;
    bool overflow = false;

    (void)memset(&events, 0, sizeof(events)); /* 返回值仅为目标地址，无需处理。 */
    if (((plx_epoll_state_t *)plx->backend_state)->inotify_fd < 0) {
        goto out;
    }

    for (;;) {
        length = read(((plx_epoll_state_t *)plx->backend_state)->inotify_fd, events.buffer, sizeof(events.buffer));
        if (length < 0) {
            if (errno == EINTR) {
                continue;
            }
            if (errno != EAGAIN && errno != EWOULDBLOCK) {
                overflow = true;
            }
            break;
        }
        if (length == 0) {
            break;
        }

        for (offset = 0u; offset < (size_t)length;
             offset += sizeof(*event) + event->len) {
            event = (const struct inotify_event *)(events.buffer + offset);
            if ((event->mask & IN_Q_OVERFLOW) != 0) {
                overflow = true;
                break;
            }
            for (index = 0u; index < ((plx_epoll_state_t *)plx->backend_state)->cache_capacity; index++) {
                if (!((plx_epoll_state_t *)plx->backend_state)->cache_slots[index].watch_active ||
                    ((plx_epoll_state_t *)plx->backend_state)->cache_slots[index].watch_fd != event->wd) {
                    continue;
                }
                if (event->wd == watched_fd && watched_changed != NULL) {
                    *watched_changed = true;
                }
                plx_cache_slot_clear(plx, &((plx_epoll_state_t *)plx->backend_state)->cache_slots[index]);
                changed = true;
            }
        }
        if (overflow) {
            break;
        }
    }

    if (overflow) {
        plx_cache_invalidate_all(plx);
        if (watched_changed != NULL) {
            *watched_changed = true;
        }
        changed = true;
    }

out:
    return changed;
}

/* 查找与 topic 目录精确匹配的缓存槽；未缓存时返回 NULL。 */
static struct plx_cache_slot_s *plx_cache_find(plx_ctx_t *plx,
                                               const char *topic_dir)
{
    struct plx_cache_slot_s *slot = NULL;
    size_t index = 0u;

    for (index = 0u; index < ((plx_epoll_state_t *)plx->backend_state)->cache_capacity; index++) {
        if (((plx_epoll_state_t *)plx->backend_state)->cache_slots[index].valid &&
            strcmp(((plx_epoll_state_t *)plx->backend_state)->cache_slots[index].dir, topic_dir) == 0) {
            slot = &((plx_epoll_state_t *)plx->backend_state)->cache_slots[index];
            break;
        }
    }
    return slot;
}

/*
 * 功能：选取可写入的缓存槽；优先复用空闲槽，全部占用时按需扩容。
 * 入参 plx：持有动态缓存数组的上下文。
 * 返回值：可用槽位；内存不足返回 NULL。
 * 备注：不再淘汰旧 topic，单个上下文可缓存任意多个 topic，避免高基数场景反复重扫。
 */
static struct plx_cache_slot_s *plx_cache_select(plx_ctx_t *plx)
{
    struct plx_cache_slot_s *grown = NULL;
    struct plx_cache_slot_s *victim = NULL;
    size_t old_capacity = ((plx_epoll_state_t *)plx->backend_state)->cache_capacity;
    size_t new_capacity = 0u;
    size_t index = 0u;

    for (index = 0u; index < old_capacity; index++) {
        if (!((plx_epoll_state_t *)plx->backend_state)->cache_slots[index].valid) {
            victim = &((plx_epoll_state_t *)plx->backend_state)->cache_slots[index];
            goto out;
        }
    }

    new_capacity = old_capacity == 0u ? PLX_CACHE_INITIAL_SLOTS
                                      : old_capacity * 2u;
    if (new_capacity <= old_capacity ||
        new_capacity > SIZE_MAX / sizeof(*grown)) {
        goto out;
    }
    grown = realloc(((plx_epoll_state_t *)plx->backend_state)->cache_slots, new_capacity * sizeof(*grown));
    if (grown == NULL) {
        goto out;
    }
    (void)memset(grown + old_capacity, 0,
                 (new_capacity - old_capacity) * sizeof(*grown)); /* 初始化新增槽。 */
    ((plx_epoll_state_t *)plx->backend_state)->cache_slots = grown;
    ((plx_epoll_state_t *)plx->backend_state)->cache_capacity = new_capacity;
    victim = &((plx_epoll_state_t *)plx->backend_state)->cache_slots[old_capacity];

out:
    return victim;
}

/* 向临时列表追加一个端点地址，容量不足时按倍数扩容。 */
static int plx_cache_append(struct plx_endpoint_list_s *list,
                            const char *topic_dir, const char *name)
{
    struct sockaddr_un *grown = NULL;
    struct sockaddr_un *slot = NULL;
    size_t capacity = 0u;
    int written = 0;
    int result = PLX_OK;

    if (list->count == list->capacity) {
        capacity = list->capacity == 0u ? 8u : list->capacity * 2u;
        grown = realloc(list->items, capacity * sizeof(*grown));
        if (grown == NULL) {
            result = PLX_ERR_NOMEM;
            goto out;
        }
        list->items = grown;
        list->capacity = capacity;
    }

    slot = &list->items[list->count];
    (void)memset(slot, 0, sizeof(*slot)); /* 返回值仅为目标地址，无需处理。 */
    slot->sun_family = AF_UNIX;
    written = snprintf(slot->sun_path, sizeof(slot->sun_path), "%s/%s",
                       topic_dir, name);
    if (written < 0 || (size_t)written >= sizeof(slot->sun_path)) {
        result = PLX_ERR_IO;
        goto out;
    }
    list->count++;

out:
    return result;
}

/*
 * 功能：扫描 topic 目录并把端点列表整体替换进指定缓存槽。
 * 入参 plx：持有 inotify 句柄和缓存数组的上下文。
 * 入参 slot：目标缓存槽，函数接管其原有列表的释放。
 * 入参 topic_dir：topic 目录路径。
 * 入参 dir_info：本次目录元数据快照，供监听不可用时回退判定。
 * 入参 stamp：本次写入的使用序号，供统计记录。
 * 返回值：成功或目录已消失返回 PLX_OK；扫描失败返回 PLX_ERR_IO 或 PLX_ERR_NOMEM。
 * 备注：先登记监听再扫描，扫描后补读事件，避免扫描窗口内新增/删除订阅者被漏掉。
 */
static int plx_cache_rebuild(plx_ctx_t *plx, struct plx_cache_slot_s *slot,
                             const char *topic_dir,
                             const struct stat *dir_info, uint64_t stamp)
{
    DIR *dir = NULL;
    struct dirent *entry = NULL;
    struct plx_endpoint_list_s fresh;
    bool watched_changed = false;
    int watched_fd = -1;
    int saved_errno = 0;
    int rv = 0;
    int result = PLX_OK;

    (void)memset(&fresh, 0, sizeof(fresh)); /* 返回值仅为目标地址，无需处理。 */
    plx_cache_drain_events(plx, -1, NULL);
    plx_cache_watch_add(plx, slot, topic_dir);
    if (slot->watch_active) {
        watched_fd = slot->watch_fd;
    }

    dir = opendir(topic_dir);
    if (dir == NULL) {
        if (errno == ENOENT) {
            plx_cache_slot_clear(plx, slot);
            goto out;
        }
        result = PLX_ERR_IO;
        goto out;
    }

    errno = 0;
    entry = readdir(dir);
    while (entry != NULL) {
        if (entry->d_name[0] != '.') {
            result = plx_cache_append(&fresh, topic_dir, entry->d_name);
            if (result != PLX_OK) {
                goto dir_cleanup;
            }
        }
        errno = 0;
        entry = readdir(dir);
    }
    saved_errno = errno;
    if (saved_errno != 0) {
        result = PLX_ERR_IO;
    }

dir_cleanup:
    rv = closedir(dir);
    if (rv < 0 && result == PLX_OK) {
        result = PLX_ERR_IO;
    }
    dir = NULL;
    if (result != PLX_OK) {
        free(fresh.items);
        fresh.items = NULL;
        plx_cache_slot_clear(plx, slot);
        goto out;
    }

    if (watched_fd >= 0) {
        plx_cache_drain_events(plx, watched_fd, &watched_changed);
        if (watched_changed) {
            free(fresh.items);
            fresh.items = NULL;
            result = PLX_ERR_AGAIN;
            goto out;
        }
    }

    free(slot->list.items);
    slot->list = fresh;
    (void)snprintf(slot->dir, sizeof(slot->dir), "%s", topic_dir);
    slot->info = *dir_info;
    slot->valid = true;
    slot->last_used = stamp;

out:
    return result;
}

/* 基于 CLOCK_MONOTONIC 计算有限等待的绝对截止点。 */
static int plx_epoll_set_deadline(struct timespec *deadline, int timeout_ms)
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
        deadline->tv_sec += 1;
        deadline->tv_nsec -= 1000000000L;
    }

out:
    return result;
}

/* 计算截止点的剩余毫秒数，向上取整且避免 int 溢出。 */
static int plx_epoll_remaining_ms(const struct timespec *deadline,
                                  int *remaining_ms)
{
    struct timespec now;
    int64_t seconds = 0;
    int64_t nanoseconds = 0;
    int64_t milliseconds = 0;
    int rv = 0;
    int result = PLX_OK;

    (void)memset(&now, 0, sizeof(now)); /* 返回值仅为目标地址，无需处理。 */
    rv = clock_gettime(CLOCK_MONOTONIC, &now);
    if (rv < 0) {
        result = PLX_ERR_IO;
        goto out;
    }

    seconds = (int64_t)deadline->tv_sec - (int64_t)now.tv_sec;
    nanoseconds = (int64_t)deadline->tv_nsec - (int64_t)now.tv_nsec;
    if (nanoseconds < 0) {
        seconds -= 1;
        nanoseconds += 1000000000LL;
    }

    if (seconds < 0) {
        *remaining_ms = 0;
        goto out;
    }

    milliseconds = seconds * 1000LL + (nanoseconds + 999999LL) / 1000000LL;
    if (milliseconds > INT_MAX) {
        milliseconds = INT_MAX;
    }
    *remaining_ms = (int)milliseconds;

out:
    return result;
}

/* 等待一个 epoll 事件；EINTR 时复用原截止点继续等待。 */
static int plx_epoll_wait(int epoll_fd, struct epoll_event *event,
                          int timeout_ms, const struct timespec *deadline)
{
    int remaining_ms = timeout_ms;
    int ready = -1;
    int result = PLX_OK;

    for (;;) {
        ready = epoll_wait(epoll_fd, event, 1, remaining_ms);
        if (ready >= 0) {
            break;
        }
        if (errno != EINTR) {
            break;
        }
        if (deadline != NULL) {
            result = plx_epoll_remaining_ms(deadline, &remaining_ms);
            if (result != PLX_OK) {
                ready = -1;
                break;
            }
            if (remaining_ms == 0) {
                ready = 0;
                break;
            }
        }
    }

    return ready;
}

/*
 * 功能：创建 epoll 实例并附着到公共上下文。
 * 入参 plx：已分配且 backend_state 为空的上下文。
 * 返回值：成功返回 PLX_OK；资源申请失败返回 PLX_ERR_NOMEM 或 PLX_ERR_IO。
 * 备注：失败时释放已申请的 epoll fd 和状态内存。
 */
int plx_backend_init(plx_ctx_t *plx)
{
    plx_epoll_state_t *state = NULL;
    int result = PLX_OK;

    state = calloc(1u, sizeof(*state));
    if (state == NULL) {
        result = PLX_ERR_NOMEM;
        goto out;
    }
    state->fd = -1;
    state->inotify_fd = -1;
    state->epoll_fd = epoll_create1(EPOLL_CLOEXEC);
    if (state->epoll_fd < 0) {
        result = PLX_ERR_IO;
        goto state_fail;
    }
    plx->backend_state = state;
    result = plx_ensure_socket(plx);
    if (result != PLX_OK) {
        goto socket_fail;
    }
    goto out;

socket_fail:
    (void)close(state->epoll_fd); /* 初始化失败，继续释放已申请资源。 */
    state->epoll_fd = -1;
    plx->backend_state = NULL;
state_fail:
    free(state);
    state = NULL;
out:
    return result;
}

/*
 * 功能：销毁 epoll 实例和私有状态。
 * 入参 plx：上下文，backend_state 可以为空。
 * 返回值：无。
 * 备注：公共层负责先退订并关闭数据 socket。
 */
void plx_backend_destroy(plx_ctx_t *plx)
{
    plx_epoll_state_t *state = NULL;

    state = plx->backend_state;
    if (state == NULL) {
        goto out;
    }
    plx_cache_reset(plx);
    if (state->fd >= 0) {
        (void)close(state->fd); /* 销毁纯发布上下文的数据 socket。 */
        state->fd = -1;
    }
    if (state->epoll_fd >= 0) {
        (void)close(state->epoll_fd); /* 销毁阶段仅继续释放资源。 */
        state->epoll_fd = -1;
    }
    free(state);
    state = NULL;
    plx->backend_state = NULL;

out:
    return;
}

/*
 * 功能：检查 epoll 后端是否可接受新操作。
 * 入参 plx：已初始化的上下文。
 * 返回值：epoll 没有永久失效状态，始终返回 PLX_OK。
 * 备注：单次系统调用错误不会把后端标记为永久失效。
 */
int plx_backend_check(plx_ctx_t *plx)
{
    int result = PLX_OK;

    (void)plx; /* epoll 后端无需额外的永久失败检查。 */
    return result;
}

/*
 * 功能：保留与 shared memory 后端一致的 topic 初始化调用流程。
 * 入参 plx：已打开上下文。
 * 入参 topic：公共层已校验的完整主题。
 * 入参 max_size：shared memory 区域大小，在 epoll 后端忽略。
 * 返回值：始终返回 PLX_OK。
 * 备注：epoll 继续使用原有 socket 数据面，不接触 daemon 或共享 arena。
 */
int plx_backend_topic_init(plx_ctx_t *plx, const char *topic, size_t max_size)
{
    int result = PLX_OK;

    (void)plx; /* epoll 无需保存 topic 分配记录。 */
    (void)topic; /* 参数已由公共层校验。 */
    (void)max_size; /* epoll 没有固定共享区域。 */
    return result;
}

/*
 * 功能：把订阅 socket 加入 epoll 可读事件集合。
 * 入参 plx：已绑定 AF_UNIX 地址的上下文。
 * 返回值：成功返回 PLX_OK；epoll_ctl 失败返回 PLX_ERR_IO。
 * 备注：只监听 EPOLLIN，并同时检查错误和挂断标志。
 */
static int plx_epoll_subscribe(plx_ctx_t *plx)
{
    plx_epoll_state_t *state = plx->backend_state;
    struct epoll_event event;
    int rv = 0;
    int result = PLX_OK;

    (void)memset(&event, 0, sizeof(event)); /* 返回值仅为目标地址，无需处理。 */
    event.events = EPOLLIN;
    event.data.fd = ((plx_epoll_state_t *)plx->backend_state)->fd;
    rv = epoll_ctl(state->epoll_fd, EPOLL_CTL_ADD, ((plx_epoll_state_t *)plx->backend_state)->fd, &event);
    if (rv < 0) {
        result = PLX_ERR_IO;
    }
    return result;
}

/*
 * 功能：从 epoll 可读事件集合移除订阅 socket。
 * 入参 plx：仍处于已订阅状态的上下文。
 * 返回值：成功或 fd 已失效返回 PLX_OK；其他失败返回 PLX_ERR_IO。
 * 备注：公共层随后删除文件端点并关闭 socket。
 */
static int plx_epoll_unsubscribe(plx_ctx_t *plx)
{
    plx_epoll_state_t *state = plx->backend_state;
    int rv = 0;
    int result = PLX_OK;

    rv = epoll_ctl(state->epoll_fd, EPOLL_CTL_DEL, ((plx_epoll_state_t *)plx->backend_state)->fd, NULL);
    if (rv < 0 && errno != ENOENT && errno != EBADF) {
        result = PLX_ERR_IO;
    }
    return result;
}

/*
 * 功能：使用非阻塞 sendto 向一个本机端点发送完整数据报。
 * 入参 plx：已持有有效 socket 的上下文。
 * 入参 address：目标 AF_UNIX 端点地址。
 * 入参 frame：完整发送帧。
 * 入参 frame_len：发送帧长度。
 * 返回值：成功或端点已消失返回 PLX_OK；接收队列已满返回 PLX_ERR_AGAIN；
 *         其他发送失败返回 PLX_ERR_IO。
 * 备注：EINTR 自动重试；不等待接收端腾空队列，背压由调用方处理。
 */
static int plx_epoll_send(plx_ctx_t *plx, const struct sockaddr_un *address,
                     const uint8_t *frame, size_t frame_len)
{
    ssize_t sent = -1;
    int saved_errno = 0;
    int result = PLX_OK;

    do {
        sent = sendto(((plx_epoll_state_t *)plx->backend_state)->fd, frame, frame_len, MSG_NOSIGNAL | MSG_DONTWAIT,
                      (const struct sockaddr *)address, sizeof(*address));
    } while (sent < 0 && errno == EINTR);

    if (sent < 0) {
        saved_errno = errno;
        if (saved_errno == EAGAIN || saved_errno == EWOULDBLOCK) {
            result = PLX_ERR_AGAIN;
        } else if (saved_errno != ENOENT && saved_errno != ECONNREFUSED) {
            result = PLX_ERR_IO;
        }
        goto out;
    }
    if ((size_t)sent != frame_len) {
        result = PLX_ERR_IO;
    }

out:
    return result;
}

/*
 * 功能：等待一个 epoll 可读事件，批量接收数据报并同步执行回调。
 * 入参 plx：已完成公共参数和订阅状态检查的上下文。
 * 入参 timeout_ms：大于 0 为有限等待，0 为立即检查，-1 为持续等待。
 * 返回值：处理一个及以上事件返回 1；超时返回 0；失败返回 PLX_ERR_* 负数。
 * 备注：就绪后用 recvmmsg 一次收取多个数据报，直到 EAGAIN；单次调用最多处理
 *       PLX_POLL_BATCH 个数据报，减少突发流量下的 recv/epoll 唤醒次数。
 */
int plx_backend_poll(plx_ctx_t *plx, int timeout_ms)
{
    plx_epoll_state_t *state = plx->backend_state;
    struct epoll_event event;
    struct timespec deadline;
    struct mmsghdr messages[8];
    struct iovec iovs[8];
    uint8_t frames[8][PLX_FRAME_SIZE];
    bool has_deadline = timeout_ms > 0;
    bool drained = false;
    int remaining_ms = timeout_ms;
    int ready = -1;
    ssize_t received = -1;
    uint32_t handled = 0u;
    unsigned int message_count = 0u;
    unsigned int message_index = 0u;
    unsigned int buffer_index = 0u;
    unsigned int request_count = 0u;
    int handle_status = PLX_OK;
    int result = PLX_OK;

    (void)memset(&event, 0, sizeof(event)); /* 返回值仅为目标地址，无需处理。 */
    (void)memset(&deadline, 0, sizeof(deadline)); /* 返回值仅为目标地址，无需处理。 */
    (void)memset(messages, 0, sizeof(messages)); /* 返回值仅为目标地址，无需处理。 */
    (void)memset(iovs, 0, sizeof(iovs)); /* 返回值仅为目标地址，无需处理。 */
    (void)memset(frames, 0, sizeof(frames)); /* 返回值仅为目标地址，无需处理。 */
    for (buffer_index = 0u; buffer_index < 8u; buffer_index++) {
        iovs[buffer_index].iov_base = frames[buffer_index];
        iovs[buffer_index].iov_len = sizeof(frames[buffer_index]);
        messages[buffer_index].msg_hdr.msg_iov = &iovs[buffer_index];
        messages[buffer_index].msg_hdr.msg_iovlen = 1u;
    }
    if (has_deadline) {
        result = plx_epoll_set_deadline(&deadline, timeout_ms);
        if (result != PLX_OK) {
            goto out;
        }
    }

    for (;;) {
        ready = plx_epoll_wait(state->epoll_fd, &event, remaining_ms,
                               has_deadline ? &deadline : NULL);
        if (ready < 0) {
            result = PLX_ERR_IO;
            goto out;
        }
        if (ready == 0) {
            result = handled > 0u ? 1 : 0;
            goto out;
        }
        if ((event.events & (EPOLLERR | EPOLLHUP)) != 0u) {
            result = PLX_ERR_IO;
            goto out;
        }
        if ((event.events & EPOLLIN) == 0u) {
            result = PLX_ERR_IO;
            goto out;
        }

        /* 把 socket 接收队列取干，减少每包一次事件等待与线程唤醒。 */
        drained = false;
        while (handled < PLX_POLL_BATCH) {
            request_count = PLX_POLL_BATCH - handled;
            if (request_count > 8u) {
                request_count = 8u;
            }
            do {
                received = recvmmsg(((plx_epoll_state_t *)plx->backend_state)->fd,
                                    messages, request_count,
                                    MSG_DONTWAIT | MSG_TRUNC, NULL);
            } while (received < 0 && errno == EINTR);
            if (received < 0) {
                drained = (errno == EAGAIN || errno == EWOULDBLOCK);
                break;
            }
            message_count = (unsigned int)received;
            if (message_count == 0u) {
                drained = true;
                break;
            }
            for (message_index = 0u; message_index < message_count;
                 message_index++) {
                handle_status = plx_internal_handle_frame(
                    plx, frames[message_index],
                    (size_t)messages[message_index].msg_len);
                if (handle_status < 0) {
                    result = handle_status;
                    goto out;
                }
                handled++;
                if (handled >= PLX_POLL_BATCH) {
                    break;
                }
            }
        }
        if (handled >= PLX_POLL_BATCH) {
            result = 1;
            goto out;
        }
        if (!drained) {
            result = PLX_ERR_IO;
            goto out;
        }
        if (handled > 0u) {
            result = 1;
            goto out;
        }

        /* 事件被消费但未取到数据报：继续按原截止点等待或立即返回。 */
        if (timeout_ms == 0) {
            result = 0;
            goto out;
        }
        if (has_deadline) {
            result = plx_epoll_remaining_ms(&deadline, &remaining_ms);
            if (result != PLX_OK) {
                result = PLX_ERR_IO;
                goto out;
            }
            if (remaining_ms == 0) {
                result = 0;
                goto out;
            }
        }
    }

out:
    return result;
}


/*
 * 功能：向当前本机订阅者直接发布一段原始字节数据。
 * 入参 plx：已打开的上下文。
 * 入参 topic：1～64 字节的精确主题字符串。
 * 入参 data：payload 起始地址；len 为 0 时允许为空。
 * 入参 len：payload 长度，最大 4096 字节。
 * 返回值：发送路径完成返回 PLX_OK；参数或发送失败返回负数。
 * 备注：阻塞等待所选后端完成；不保留 data 副本，不经过 plexusd。
 */
int plx_backend_pub(plx_ctx_t *plx, const char *topic, const void *data, size_t len)
{
    char topic_dir[160];
    uint8_t frame[PLX_FRAME_SIZE];
    struct stat dir_info;
    struct plx_cache_slot_s *slot = NULL;
    size_t topic_len = 0;
    size_t index = 0u;
    bool dir_exists = false;
    bool cache_hit = false;
    int send_status = PLX_OK;
    int check_status = PLX_OK;
    int result = PLX_OK;

    (void)memset(topic_dir, 0, sizeof(topic_dir)); /* 返回值仅为目标地址，无需处理。 */
    (void)memset(frame, 0, sizeof(frame)); /* 返回值仅为目标地址，无需处理。 */
    (void)memset(&dir_info, 0, sizeof(dir_info)); /* 返回值仅为目标地址，无需处理。 */
    if (plx == NULL || !plx_internal_valid_topic(topic, &topic_len)) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    if (len > PLX_MAX_PAYLOAD || (len > 0u && data == NULL)) {
        result = PLX_ERR_INVAL;
        goto out;
    }

    result = plx_backend_check(plx);
    if (result != PLX_OK) {
        goto out;
    }
    result = plx_ensure_socket(plx);
    if (result != PLX_OK) {
        goto out;
    }
    result = plx_build_topic_path(topic, topic_dir, sizeof(topic_dir));
    if (result != PLX_OK) {
        goto out;
    }

    /* 监听可用时直接查缓存，不再对 topic 目录执行 lstat。 */
    (void)plx_cache_drain_events(plx, -1, NULL);
    slot = plx_cache_find(plx, topic_dir);
    if (slot != NULL && slot->watch_active) {
        cache_hit = true;
    }

    if (!cache_hit) {
        result = plx_prepare_topic_dir(topic, topic_dir, sizeof(topic_dir),
                                       false, &((plx_epoll_state_t *)plx->backend_state)->runtime_ready, &dir_info,
                                       &dir_exists);
        if (result != PLX_OK) {
            goto out;
        }
        if (!dir_exists) {
            slot = plx_cache_find(plx, topic_dir);
            if (slot != NULL) {
                plx_cache_slot_clear(plx, slot);
            }
            result = PLX_OK;
            goto out;
        }

        slot = plx_cache_find(plx, topic_dir);
        if (slot != NULL) {
            if (slot->watch_active) {
                cache_hit = true;
            } else {
                cache_hit = plx_cache_match(&slot->info, &dir_info);
            }
        }
        if (!cache_hit) {
            slot = plx_cache_find(plx, topic_dir);
            if (slot != NULL) {
                plx_cache_slot_clear(plx, slot);
            }
            slot = plx_cache_select(plx);
            if (slot == NULL) {
                result = PLX_ERR_NOMEM;
                goto out;
            }
            ((plx_epoll_state_t *)plx->backend_state)->cache_clock++;
            result = plx_cache_rebuild(plx, slot, topic_dir, &dir_info,
                                       ((plx_epoll_state_t *)plx->backend_state)->cache_clock);
            if (result != PLX_OK) {
                goto out;
            }
        }
    }

    if (slot == NULL || !slot->valid) {
        result = PLX_OK;
        goto out;
    }

    /* 组帧：1 字节 topic 长度 + topic + payload。 */
    frame[0] = (uint8_t)topic_len;
    (void)memcpy(frame + 1u, topic, topic_len); /* 返回值仅为目标地址，无需处理。 */
    if (len > 0u) {
        (void)memcpy(frame + 1u + topic_len, data, len); /* 返回值仅为目标地址，无需处理。 */
    }
    ((plx_epoll_state_t *)plx->backend_state)->cache_clock++;
    slot->last_used = ((plx_epoll_state_t *)plx->backend_state)->cache_clock;

    /* 逐端点发送；保留首个错误，后端失效时提前结束。 */
    while (index < slot->list.count) {
        send_status = plx_epoll_send(plx, &slot->list.items[index], frame,
                                       1u + topic_len + len);
        if (send_status != PLX_OK) {
            if (result == PLX_OK) {
                result = send_status;
            }
            check_status = plx_backend_check(plx);
            if (check_status != PLX_OK) {
                goto out;
            }
        }
        index++;
    }

out:
    return result;
}


/*
 * 功能：订阅一个精确匹配的 topic，并登记同步回调。
 * 入参 plx：已打开且尚未订阅的上下文。
 * 入参 plx->topic：最简实现中的完整主题字符串，不支持通配符。
 * 入参 cb：收到匹配消息时执行的回调，不得为空。
 * 入参 ud：原样传给回调的用户指针，库不取得其所有权。
 * 返回值：成功返回正数订阅 ID；失败返回 PLX_ERR_* 负数。
 * 备注：每个上下文只支持一个订阅；重复订阅须先成功退订。
 */
int plx_backend_subscribe(plx_ctx_t *plx)
{
    struct sockaddr_un address;
    char topic_dir[160];
    size_t topic_len = 0;
    static unsigned long sequence = 0u;
    int written = 0;
    int rv = 0;
    int result = PLX_OK;

    (void)memset(&address, 0, sizeof(address)); /* 返回值仅为目标地址，无需处理。 */
    (void)memset(topic_dir, 0, sizeof(topic_dir)); /* 返回值仅为目标地址，无需处理。 */
    if (plx == NULL || plx->callback == NULL || plx->subscribed ||
        !plx_internal_valid_topic(plx->topic, &topic_len)) {
        result = PLX_ERR_INVAL;
        goto out;
    }

    result = plx_backend_check(plx);
    if (result != PLX_OK) {
        goto out;
    }
    result = plx_prepare_topic_dir(plx->topic, topic_dir, sizeof(topic_dir), true,
                                   &((plx_epoll_state_t *)plx->backend_state)->runtime_ready, NULL, NULL);
    if (result != PLX_OK) {
        goto out;
    }
    result = plx_ensure_socket(plx);
    if (result != PLX_OK) {
        goto topic_fail;
    }

    sequence++;
    address.sun_family = AF_UNIX;
    written = snprintf(address.sun_path, sizeof(address.sun_path), "%s/%ld-%lu",
                       topic_dir, (long)getpid(), sequence);
    if (written < 0 || (size_t)written >= sizeof(address.sun_path)) {
        result = PLX_ERR_IO;
        goto socket_fail;
    }
    rv = bind(((plx_epoll_state_t *)plx->backend_state)->fd, (struct sockaddr *)&address, sizeof(address));
    if (rv < 0) {
        result = PLX_ERR_IO;
        goto socket_fail;
    }

    /* 返回值仅为目标地址，无需处理。 */
    (void)memcpy(((plx_epoll_state_t *)plx->backend_state)->endpoint, address.sun_path, (size_t)written + 1u);
    result = plx_epoll_subscribe(plx);
    if (result != PLX_OK) {
        goto bind_fail;
    }

    result = 1;
    goto out;

bind_fail:
    rv = unlink(address.sun_path);
    if (rv < 0 && errno != ENOENT) {
        result = PLX_ERR_IO;
    }
socket_fail:
    (void)close(((plx_epoll_state_t *)plx->backend_state)->fd); /* 解除 bind，确保后续订阅使用全新 socket。 */
    ((plx_epoll_state_t *)plx->backend_state)->fd = -1;
    (void)memset(((plx_epoll_state_t *)plx->backend_state)->endpoint, 0, sizeof(((plx_epoll_state_t *)plx->backend_state)->endpoint)); /* 返回值仅为目标地址，无需处理。 */
topic_fail:
    rv = rmdir(topic_dir);
    if (rv < 0 && errno != ENOENT && errno != ENOTEMPTY) {
        result = PLX_ERR_IO;
    }
out:
    return result;
}


/*
 * 功能：退订当前 topic，删除本机发现端点并释放后端订阅兴趣。
 * 入参 plx：具有有效订阅的上下文。
 * 入参 id：plx_subscribe 返回的订阅 ID；最简版本只接受 1。
 * 返回值：成功返回 PLX_OK；状态、参数或清理失败返回负数。
 * 备注：只清理后端资源；公共层在成功后清除订阅状态，失败可重试。
 */
int plx_backend_unsubscribe(plx_ctx_t *plx)
{
    int result = PLX_OK;

    result = plx_release_subscription(plx);

    (void)close(((plx_epoll_state_t *)plx->backend_state)->fd); /* 解除 AF_UNIX 本地地址绑定，便于后续重订阅。 */
    ((plx_epoll_state_t *)plx->backend_state)->fd = -1;
    (void)memset(((plx_epoll_state_t *)plx->backend_state)->endpoint, 0, sizeof(((plx_epoll_state_t *)plx->backend_state)->endpoint)); /* 返回值仅为目标地址，无需处理。 */
    return result;
}


#endif
