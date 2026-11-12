/*
 * 创建日期: 2026-11-06
 * 功能: 最简本机直接发布订阅库的公共接口、端点发现和报文校验。
 * 历史:
 *   2026-11-06 初版，使用文件系统发现端点。
 *   2026-11-11 拆分公共层与 epoll/io_uring A/B 后端，保持公共 ABI 不变。
 */

#include "internal.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/inotify.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

/* 计算与原端点格式兼容的 FNV-1a 64 位 topic 哈希。 */
static uint64_t plx_topic_hash(const char *topic)
{
    uint64_t hash = UINT64_C(14695981039346656037);

    while (*topic != '\0') {
        hash ^= (uint8_t)*topic;
        hash *= UINT64_C(1099511628211);
        topic++;
    }
    return hash;
}

/* 校验 topic 非空且长度不超过 PLX_MAX_TOPIC，并可返回实际长度。 */
static bool plx_is_valid_topic(const char *topic, size_t *topic_len)
{
    size_t length = 0;
    bool valid = false;

    if (topic != NULL) {
        length = strnlen(topic, PLX_MAX_TOPIC + 1u);
        if (length > 0u && length <= PLX_MAX_TOPIC) {
            valid = true;
        }
    }
    if (valid && topic_len != NULL) {
        *topic_len = length;
    }
    return valid;
}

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
                       (unsigned long)getuid(), plx_topic_hash(topic));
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
                       plx_topic_hash(topic));
    if (written < 0 || (size_t)written >= path_size) {
        result = PLX_ERR_IO;
        goto out;
    }

    if (create) {
        rv = mkdir(path, 0700);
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

    if (plx->fd >= 0) {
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
    plx->fd = fd;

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
    result = plx_backend_unsubscribe(plx);
    rv = unlink(plx->endpoint);
    if (rv < 0 && errno != ENOENT) {
        result = PLX_ERR_IO;
    }

    rv = snprintf(topic_dir, sizeof(topic_dir), "/tmp/plx-%lu/%016" PRIx64,
                  (unsigned long)getuid(), plx_topic_hash(plx->topic));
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

    if (slot->watch_active && plx->inotify_fd >= 0) {
        rv = inotify_rm_watch(plx->inotify_fd, slot->watch_fd);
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

    if (plx->cache != NULL) {
        for (index = 0u; index < plx->cache_capacity; index++) {
            plx_cache_slot_clear(plx, &plx->cache[index]);
        }
        free(plx->cache);
        plx->cache = NULL;
    }
    plx->cache_capacity = 0u;
    plx->cache_clock = 0u;
    if (plx->inotify_fd >= 0) {
        (void)close(plx->inotify_fd); /* 关闭监听句柄会释放其全部 watch。 */
        plx->inotify_fd = -1;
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

    if (plx->inotify_fd >= 0) {
        goto out;
    }
    fd = inotify_init1(IN_NONBLOCK | IN_CLOEXEC);
    if (fd < 0) {
        result = PLX_ERR_IO;
        goto out;
    }
    plx->inotify_fd = fd;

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
    watch_fd = inotify_add_watch(plx->inotify_fd, topic_dir,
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

    for (index = 0u; index < plx->cache_capacity; index++) {
        plx_cache_slot_clear(plx, &plx->cache[index]);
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
    if (plx->inotify_fd < 0) {
        goto out;
    }

    for (;;) {
        length = read(plx->inotify_fd, events.buffer, sizeof(events.buffer));
        if (length < 0) {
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
            for (index = 0u; index < plx->cache_capacity; index++) {
                if (!plx->cache[index].watch_active ||
                    plx->cache[index].watch_fd != event->wd) {
                    continue;
                }
                if (event->wd == watched_fd && watched_changed != NULL) {
                    *watched_changed = true;
                }
                plx_cache_slot_clear(plx, &plx->cache[index]);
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

    for (index = 0u; index < plx->cache_capacity; index++) {
        if (plx->cache[index].valid &&
            strcmp(plx->cache[index].dir, topic_dir) == 0) {
            slot = &plx->cache[index];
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
    size_t old_capacity = plx->cache_capacity;
    size_t new_capacity = 0u;
    size_t index = 0u;

    for (index = 0u; index < old_capacity; index++) {
        if (!plx->cache[index].valid) {
            victim = &plx->cache[index];
            goto out;
        }
    }

    new_capacity = old_capacity == 0u ? PLX_CACHE_INITIAL_SLOTS
                                      : old_capacity * 2u;
    if (new_capacity <= old_capacity ||
        new_capacity > SIZE_MAX / sizeof(*grown)) {
        goto out;
    }
    grown = realloc(plx->cache, new_capacity * sizeof(*grown));
    if (grown == NULL) {
        goto out;
    }
    (void)memset(grown + old_capacity, 0,
                 (new_capacity - old_capacity) * sizeof(*grown)); /* 初始化新增槽。 */
    plx->cache = grown;
    plx->cache_capacity = new_capacity;
    victim = &plx->cache[old_capacity];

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

/*
 * 功能：校验并处理一个本机数据报，精确匹配 topic 后同步执行回调。
 * 入参 plx：已完成订阅且回调有效的上下文。
 * 入参 frame：接收帧缓冲区，不得为空。
 * 入参 frame_len：数据报实际长度，可以大于接收缓冲区以表示截断。
 * 返回值：处理或丢弃一个事件返回 1；帧非法返回 PLX_ERR_PROTO。
 * 备注：消息指针仅在本次同步回调期间有效。
 */
int plx_internal_handle_frame(plx_ctx_t *plx, const uint8_t *frame,
                              size_t frame_len)
{
    plx_msg_t message;
    char topic[PLX_MAX_TOPIC + 1u];
    size_t topic_len = 0;
    size_t payload_len = 0;
    const uint8_t *nul = NULL;
    int result = PLX_OK;

    (void)memset(&message, 0, sizeof(message)); /* 返回值仅为目标地址，无需处理。 */
    (void)memset(topic, 0, sizeof(topic)); /* 返回值仅为目标地址，无需处理。 */
    if (frame_len > PLX_FRAME_SIZE) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    if (frame_len < 2u) {
        result = PLX_ERR_PROTO;
        goto out;
    }

    topic_len = frame[0];
    if (topic_len == 0u || topic_len > PLX_MAX_TOPIC) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    if (frame_len < 1u + topic_len) {
        result = PLX_ERR_PROTO;
        goto out;
    }

    nul = memchr(frame + 1u, '\0', topic_len);
    if (nul != NULL) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    if (topic_len != strlen(plx->topic) ||
        memcmp(frame + 1u, plx->topic, topic_len) != 0) {
        result = 1;
        goto out;
    }

    payload_len = frame_len - 1u - topic_len;
    if (payload_len > PLX_MAX_PAYLOAD) {
        result = PLX_ERR_PROTO;
        goto out;
    }

    (void)memcpy(topic, frame + 1u, topic_len); /* 返回值仅为目标地址，无需处理。 */
    topic[topic_len] = '\0';
    message.topic = topic;
    message.data = frame + 1u + topic_len;
    message.len = payload_len;
    plx->callback(&message, plx->user_data);
    result = 1;

out:
    return result;
}

/*
 * 功能：打开并初始化一个 Plexus 上下文。
 * 入参 cfg：NULL 使用默认配置；非 NULL 时校验 size 字段。
 * 返回值：成功返回上下文指针；失败返回 NULL。
 * 备注：上下文必须最终由 plx_close 释放，默认后端由编译期宏选择。
 */
plx_ctx_t *plx_open(const plx_config_t *cfg)
{
    plx_ctx_t *plx = NULL;
    int result = PLX_OK;

    if (cfg != NULL && cfg->size != sizeof(*cfg)) {
        goto out;
    }
    plx = calloc(1u, sizeof(*plx));
    if (plx == NULL) {
        goto out;
    }
    plx->fd = -1;
    plx->inotify_fd = -1;

    result = plx_backend_init(plx);
    if (result != PLX_OK) {
        goto context_fail;
    }
    result = plx_ensure_socket(plx);
    if (result != PLX_OK) {
        goto backend_fail;
    }
    goto out;

backend_fail:
    plx_backend_destroy(plx);
context_fail:
    free(plx);
    plx = NULL;
out:
    return plx;
}

/*
 * 功能：关闭上下文并释放后端、订阅目录、socket 和内存资源。
 * 入参 plx：plx_open 返回的上下文；允许传入 NULL。
 * 返回值：无。
 * 备注：回调不得在调用线程以外的线程中访问此上下文。
 */
void plx_close(plx_ctx_t *plx)
{
    int result = PLX_OK;

    if (plx == NULL) {
        goto out;
    }
    if (plx->subscribed) {
        result = plx_release_subscription(plx);
        (void)result; /* close 不返回错误，仍继续释放其余资源。 */
    }
    if (plx->fd >= 0) {
        (void)close(plx->fd); /* close 阶段仅继续释放资源。 */
        plx->fd = -1;
    }
    plx_backend_destroy(plx);
    plx_cache_reset(plx);
    free(plx);
    plx = NULL;

out:
    return;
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
int plx_pub(plx_ctx_t *plx, const char *topic, const void *data, size_t len)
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
    if (plx == NULL || !plx_is_valid_topic(topic, &topic_len)) {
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
                                       false, &plx->runtime_ready, &dir_info,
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
            slot = plx_cache_select(plx);
            if (slot == NULL) {
                result = PLX_ERR_NOMEM;
                goto out;
            }
            plx->cache_clock++;
            result = plx_cache_rebuild(plx, slot, topic_dir, &dir_info,
                                       plx->cache_clock);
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
    plx->cache_clock++;
    slot->last_used = plx->cache_clock;

    /* 逐端点发送；保留首个错误，后端失效时提前结束。 */
    while (index < slot->list.count) {
        send_status = plx_backend_send(plx, &slot->list.items[index], frame,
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
 * 入参 pattern：最简实现中的完整主题字符串，不支持通配符。
 * 入参 cb：收到匹配消息时执行的回调，不得为空。
 * 入参 ud：原样传给回调的用户指针，库不取得其所有权。
 * 返回值：成功返回正数订阅 ID；失败返回 PLX_ERR_* 负数。
 * 备注：每个上下文只支持一个订阅；重复订阅须先成功退订。
 */
plx_sub_id_t plx_subscribe(plx_ctx_t *plx, const char *pattern, plx_cb_t cb,
                           void *ud)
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
    if (plx == NULL || cb == NULL || plx->subscribed ||
        !plx_is_valid_topic(pattern, &topic_len)) {
        result = PLX_ERR_INVAL;
        goto out;
    }

    result = plx_backend_check(plx);
    if (result != PLX_OK) {
        goto out;
    }
    result = plx_prepare_topic_dir(pattern, topic_dir, sizeof(topic_dir), true,
                                   &plx->runtime_ready, NULL, NULL);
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
    rv = bind(plx->fd, (struct sockaddr *)&address, sizeof(address));
    if (rv < 0) {
        result = PLX_ERR_IO;
        goto socket_fail;
    }

    /* 返回值仅为目标地址，无需处理。 */
    (void)memcpy(plx->endpoint, address.sun_path, (size_t)written + 1u);
    (void)memcpy(plx->topic, pattern, topic_len + 1u); /* 返回值仅为目标地址，无需处理。 */
    plx->callback = cb;
    plx->user_data = ud;
    result = plx_backend_subscribe(plx);
    if (result != PLX_OK) {
        goto bind_fail;
    }

    plx->subscribed = true;
    result = 1;
    goto out;

bind_fail:
    rv = unlink(address.sun_path);
    if (rv < 0 && errno != ENOENT) {
        result = PLX_ERR_IO;
    }
socket_fail:
    (void)close(plx->fd); /* 解除 bind，确保后续订阅使用全新 socket。 */
    plx->fd = -1;
    (void)memset(plx->endpoint, 0, sizeof(plx->endpoint)); /* 返回值仅为目标地址，无需处理。 */
    (void)memset(plx->topic, 0, sizeof(plx->topic)); /* 返回值仅为目标地址，无需处理。 */
    plx->callback = NULL;
    plx->user_data = NULL;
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
 * 备注：清理失败仍继续释放后续资源，避免资源泄漏。
 */
int plx_unsubscribe(plx_ctx_t *plx, plx_sub_id_t id)
{
    int result = PLX_OK;

    if (plx == NULL || id != 1) {
        result = PLX_ERR_NOTFOUND;
        goto out;
    }
    if (!plx->subscribed) {
        result = PLX_ERR_NOTFOUND;
        goto out;
    }

    result = plx_release_subscription(plx);

    (void)close(plx->fd); /* 解除 AF_UNIX 本地地址绑定，便于后续重订阅。 */
    plx->fd = -1;
    plx->subscribed = false;
    (void)memset(plx->endpoint, 0, sizeof(plx->endpoint)); /* 返回值仅为目标地址，无需处理。 */
    (void)memset(plx->topic, 0, sizeof(plx->topic)); /* 返回值仅为目标地址，无需处理。 */
    plx->callback = NULL;
    plx->user_data = NULL;

out:
    return result;
}

/*
 * 功能：由所选后端等待一个订阅事件，并同步触发对应回调。
 * 入参 plx：已订阅的上下文。
 * 入参 timeout_ms：大于 0 为有限等待，0 为立即检查，-1 为持续等待。
 * 返回值：处理一个事件返回 1；超时返回 0；失败返回 PLX_ERR_* 负数。
 * 备注：回调中可再次调用 lib 接口；每次 poll 最多处理一个消息。
 */
int plx_poll(plx_ctx_t *plx, int timeout_ms)
{
    int result = PLX_OK;

    if (plx == NULL || timeout_ms < -1) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    if (!plx->subscribed || plx->callback == NULL) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    result = plx_backend_poll(plx, timeout_ms);

out:
    return result;
}
