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

/* 构造并校验 topic 目录；create=false 时只探测，不创建目录。 */
static int plx_prepare_topic_dir(const char *topic, char *path,
                                 size_t path_size, bool create,
                                 struct stat *dir_info, bool *dir_exists)
{
    char runtime_dir[64];
    int written = 0;
    struct stat info;
    int rv = 0;
    int result = PLX_OK;
    bool exists = false;

    (void)memset(runtime_dir, 0, sizeof(runtime_dir)); /* 返回值仅为目标地址，无需处理。 */
    (void)memset(&info, 0, sizeof(info)); /* 返回值仅为目标地址，无需处理。 */
    if (create) {
        result = plx_prepare_runtime_dir(runtime_dir, sizeof(runtime_dir));
        if (result != PLX_OK) {
            goto out;
        }
    } else {
        written = snprintf(runtime_dir, sizeof(runtime_dir), "/tmp/plx-%lu",
                           (unsigned long)getuid());
        if (written < 0 || (size_t)written >= sizeof(runtime_dir)) {
            result = PLX_ERR_IO;
            goto out;
        }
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

/* 释放端点缓存并清空目录快照，使下一次发布重新扫描目录。 */
static void plx_cache_reset(plx_ctx_t *plx)
{
    free(plx->cache.items);
    plx->cache.items = NULL;
    plx->cache.count = 0u;
    plx->cache.capacity = 0u;
    plx->cache_valid = false;
    (void)memset(plx->cache_dir, 0, sizeof(plx->cache_dir)); /* 返回值仅为目标地址，无需处理。 */
    (void)memset(&plx->cache_info, 0, sizeof(plx->cache_info)); /* 返回值仅为目标地址，无需处理。 */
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

/* 扫描 topic 目录并把端点列表整体替换进缓存；目录消失时清空缓存。 */
static int plx_cache_rebuild(plx_ctx_t *plx, const char *topic_dir,
                             const struct stat *dir_info)
{
    DIR *dir = NULL;
    struct dirent *entry = NULL;
    struct plx_endpoint_list_s fresh;
    int saved_errno = 0;
    int rv = 0;
    int result = PLX_OK;

    (void)memset(&fresh, 0, sizeof(fresh)); /* 返回值仅为目标地址，无需处理。 */
    dir = opendir(topic_dir);
    if (dir == NULL) {
        if (errno == ENOENT) {
            plx_cache_reset(plx);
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
        goto out;
    }

    free(plx->cache.items);
    plx->cache = fresh;
    (void)memset(plx->cache_dir, 0, sizeof(plx->cache_dir)); /* 返回值仅为目标地址，无需处理。 */
    (void)snprintf(plx->cache_dir, sizeof(plx->cache_dir), "%s", topic_dir);
    plx->cache_info = *dir_info;
    plx->cache_valid = true;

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
    result = plx_prepare_topic_dir(topic, topic_dir, sizeof(topic_dir), false,
                                   &dir_info, &dir_exists);
    if (result != PLX_OK) {
        goto out;
    }
    if (!dir_exists) {
        plx_cache_reset(plx);
        goto out;
    }

    /* 组帧：1 字节 topic 长度 + topic + payload。 */
    frame[0] = (uint8_t)topic_len;
    (void)memcpy(frame + 1u, topic, topic_len); /* 返回值仅为目标地址，无需处理。 */
    if (len > 0u) {
        (void)memcpy(frame + 1u + topic_len, data, len); /* 返回值仅为目标地址，无需处理。 */
    }

    /* 目录元数据未变时直接复用上次扫描到的端点，跳过 opendir/readdir。 */
    if (plx->cache_valid) {
        cache_hit = strcmp(plx->cache_dir, topic_dir) == 0 &&
                    plx->cache_info.st_dev == dir_info.st_dev &&
                    plx->cache_info.st_ino == dir_info.st_ino &&
                    plx->cache_info.st_size == dir_info.st_size &&
                    plx->cache_info.st_mtim.tv_sec == dir_info.st_mtim.tv_sec &&
                    plx->cache_info.st_mtim.tv_nsec == dir_info.st_mtim.tv_nsec &&
                    plx->cache_info.st_ctim.tv_sec == dir_info.st_ctim.tv_sec &&
                    plx->cache_info.st_ctim.tv_nsec == dir_info.st_ctim.tv_nsec;
    }
    if (!cache_hit) {
        result = plx_cache_rebuild(plx, topic_dir, &dir_info);
        if (result != PLX_OK) {
            goto out;
        }
        if (!plx->cache_valid) {
            goto out;
        }
    }

    /* 逐端点发送；保留首个错误，后端失效时提前结束。 */
    while (index < plx->cache.count) {
        send_status = plx_backend_send(plx, &plx->cache.items[index], frame,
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
                                   NULL, NULL);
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
