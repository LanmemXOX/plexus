/*
 * 创建日期: 2026-11-09
 * 功能: Plexus 最小本机发布/订阅库的本机直接收发实现。
 * 历史:
 *   2026-11-10 按 doc/coding-standards.md 统一命名、声明位置、返回值检查和单一出口。
 */

#include <plexus/plexus.h>

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>

#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif

#define PLX_FRAME_SIZE (1u + (PLX_MAX_TOPIC + PLX_MAX_PAYLOAD))
#define PLX_ENDPOINT_MAX (sizeof(((struct sockaddr_un *)0)->sun_path))

struct plx_ctx_s {
    int fd;
    int epoll_fd;
    bool subscribed;
    char topic[PLX_MAX_TOPIC + 1u];
    char endpoint[PLX_ENDPOINT_MAX];
    plx_cb_t callback;
    void *user_data;
};

/*
 * 校验 topic 长度。
 * 参数: topic 可为 NULL。
 * 返回: 长度在 1..PLX_MAX_TOPIC 时返回 true，否则返回 false。
 */
static bool plx_is_valid_topic(const char *topic)
{
    size_t len = 0u;
    bool valid = false;

    if (topic == NULL) {
        goto out;
    }
    len = strnlen(topic, PLX_MAX_TOPIC + 1u);
    if ((len > 0u) && (len <= PLX_MAX_TOPIC)) {
        valid = true;
    }
out:
    return valid;
}

/*
 * 计算 topic 的 FNV-1a 64 位哈希目录。
 * 参数: out 为输出缓冲；out_size 为缓冲长度；topic 为已校验的非空 topic。
 * 返回: PLX_OK 或 PLX_ERR_LIMIT。
 */
static int plx_build_topic_dir(char *out, size_t out_size, const char *topic)
{
    uint64_t hash = UINT64_C(14695981039346656037);
    const unsigned char *cursor = (const unsigned char *)topic;
    size_t written_size = 0u;
    int written = 0;
    int result = PLX_OK;

    while (*cursor != '\0') {
        hash ^= *cursor;
        cursor++;
        hash *= UINT64_C(1099511628211);
    }

    written = snprintf(out, out_size, "/tmp/plx-%lu/%016" PRIx64,
                       (unsigned long)getuid(), hash);
    if (written < 0) {
        result = PLX_ERR_LIMIT;
        goto out;
    }
    written_size = (size_t)written;
    if (written_size >= out_size) {
        result = PLX_ERR_LIMIT;
    }
out:
    return result;
}

/*
 * 创建根目录和 topic 目录。
 * 参数: directory 为已计算出的 topic 目录。
 * 返回: PLX_OK 或 PLX_ERR_IO。
 */
static int plx_make_topic_dir(const char *directory)
{
    char root[40];
    size_t written_size = 0u;
    int written = 0;
    int result = PLX_OK;
    int rv = 0;

    written = snprintf(root, sizeof(root), "/tmp/plx-%lu", (unsigned long)getuid());
    if (written < 0) {
        result = PLX_ERR_LIMIT;
        goto out;
    }
    written_size = (size_t)written;
    if (written_size >= sizeof(root)) {
        result = PLX_ERR_LIMIT;
        goto out;
    }

    rv = mkdir(root, 0700);
    if (rv < 0) {
        if (errno != EEXIST) {
            result = PLX_ERR_IO;
            goto out;
        }
    }
    rv = mkdir(directory, 0700);
    if (rv < 0) {
        if (errno != EEXIST) {
            result = PLX_ERR_IO;
            goto out;
        }
    }
out:
    return result;
}

/*
 * 拼接目录和端点名。
 * 参数: out/out_size 为输出缓冲与长度；directory/name 为已校验的输入。
 * 返回: PLX_OK 或 PLX_ERR_LIMIT。
 */
static int plx_join_path(char *out, size_t out_size,
                         const char *directory, const char *name)
{
    size_t written_size = 0u;
    int written = 0;
    int result = PLX_OK;

    written = snprintf(out, out_size, "%s/%s", directory, name);
    if (written < 0) {
        result = PLX_ERR_LIMIT;
        goto out;
    }
    written_size = (size_t)written;
    if (written_size >= out_size) {
        result = PLX_ERR_LIMIT;
    }
out:
    return result;
}

/*
 * 创建 AF_UNIX datagram socket，并设置 close-on-exec。
 * 参数: 无。
 * 返回: 成功返回 fd，失败返回 -1。
 */
static int plx_create_socket(void)
{
    int fd = -1;
    int rv = 0;

    fd = socket(AF_UNIX, SOCK_DGRAM, 0);
    if (fd < 0) {
        goto out;
    }
    rv = fcntl(fd, F_SETFD, FD_CLOEXEC);
    if (rv < 0) {
        (void)close(fd); /* 创建失败后 fd 即将丢弃，关闭失败不影响返回值 */
        fd = -1;
    }
out:
    return fd;
}

/*
 * 确保上下文已有可用的发送/订阅 socket。
 * 参数: plx 为已通过外层非空检查的上下文。
 * 返回: PLX_OK 或 PLX_ERR_IO。
 */
static int plx_ensure_socket(plx_ctx_t *plx)
{
    int fd = -1;
    int result = PLX_OK;

    if (plx->fd >= 0) {
        goto out;
    }
    fd = plx_create_socket();
    if (fd < 0) {
        result = PLX_ERR_IO;
        goto out;
    }
    plx->fd = fd;
out:
    return result;
}

plx_ctx_t *plx_open(const plx_config_t *cfg)
{
    plx_ctx_t *plx = NULL;
    int rv = 0;

    if (cfg != NULL) {
        if (cfg->size != sizeof(*cfg)) {
            goto out;
        }
    }

    plx = calloc(1u, sizeof(*plx));
    if (plx == NULL) {
        goto out;
    }
    plx->fd = -1;
    plx->epoll_fd = -1;

    rv = epoll_create1(0);
    if (rv < 0) {
        plx_close(plx);
        plx = NULL;
        goto out;
    }
    plx->epoll_fd = rv;

    rv = fcntl(plx->epoll_fd, F_SETFD, FD_CLOEXEC);
    if (rv < 0) {
        plx_close(plx);
        plx = NULL;
        goto out;
    }

    rv = plx_ensure_socket(plx);
    if (rv != PLX_OK) {
        plx_close(plx);
        plx = NULL;
    }
out:
    return plx;
}

void plx_close(plx_ctx_t *plx)
{
    if (plx == NULL) {
        goto out;
    }
    if (plx->subscribed == true) {
        (void)plx_unsubscribe(plx, 1); /* 关闭路径继续释放资源，退订失败不阻断 */
    }
    if (plx->fd >= 0) {
        (void)close(plx->fd); /* 已进入关闭路径，close 失败无法再补救 */
        plx->fd = -1;
    }
    if (plx->epoll_fd >= 0) {
        (void)close(plx->epoll_fd); /* 同上，释放顺序由 close 保证 */
        plx->epoll_fd = -1;
    }
    free(plx);
    plx = NULL;
out:
    return;
}

int plx_pub(plx_ctx_t *plx, const char *topic, const void *data, size_t len)
{
    uint8_t frame[PLX_FRAME_SIZE];
    char directory[64];
    DIR *dir = NULL;
    struct dirent *entry = NULL;
    struct sockaddr_un address;
    size_t topic_len = 0u;
    size_t header_len = 0u;
    size_t frame_len = 0u;
    ssize_t written = 0;
    int path_status = PLX_OK;
    int result = PLX_OK;
    int rv = 0;
    int name_cmp = 0;
    bool topic_valid = false;

    if (plx == NULL) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    topic_valid = plx_is_valid_topic(topic);
    if (topic_valid != true) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    if (len > PLX_MAX_PAYLOAD) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    if ((len > 0u) && (data == NULL)) {
        result = PLX_ERR_INVAL;
        goto out;
    }

    rv = plx_ensure_socket(plx);
    if (rv != PLX_OK) {
        result = PLX_ERR_IO;
        goto out;
    }

    topic_len = strlen(topic);
    header_len = 1u + topic_len;
    frame_len = header_len + len;
    frame[0] = (uint8_t)topic_len;
    (void)memcpy(frame + 1u, topic, topic_len); /* 返回值仅为目标指针，无需检查 */
    if (len > 0u) {
        (void)memcpy(frame + header_len, data, len); /* 返回值仅为目标指针，无需检查 */
    }

    rv = plx_build_topic_dir(directory, sizeof(directory), topic);
    if (rv != PLX_OK) {
        result = rv;
        goto out;
    }

    dir = opendir(directory);
    if (dir == NULL) {
        if (errno == ENOENT) {
            result = PLX_OK;
        } else {
            result = PLX_ERR_IO;
        }
        goto out;
    }

    for (;;) {
        errno = 0;
        entry = readdir(dir);
        if (entry == NULL) {
            if ((errno != 0) && (result == PLX_OK)) {
                result = PLX_ERR_IO;
            }
            break;
        }

        name_cmp = strcmp(entry->d_name, ".");
        if (name_cmp == 0) {
            continue;
        }
        name_cmp = strcmp(entry->d_name, "..");
        if (name_cmp == 0) {
            continue;
        }

        (void)memset(&address, 0, sizeof(address)); /* 返回值仅为目标指针，无需检查 */
        address.sun_family = AF_UNIX;
        path_status = plx_join_path(address.sun_path, sizeof(address.sun_path),
                                    directory, entry->d_name);
        if (path_status != PLX_OK) {
            if (result == PLX_OK) {
                result = path_status;
            }
            continue;
        }

        written = sendto(plx->fd, frame, frame_len, MSG_NOSIGNAL,
                         (struct sockaddr *)&address, sizeof(address));
        if (written < 0) {
            if (errno != ENOENT) {
                if (errno != ECONNREFUSED) {
                    if (result == PLX_OK) {
                        result = PLX_ERR_IO;
                    }
                }
            }
        } else if ((size_t)written != frame_len) {
            /* datagram 不应出现短写；出现时按发送失败处理。 */
            if (result == PLX_OK) {
                result = PLX_ERR_IO;
            }
        }
    }
out:
    if (dir != NULL) {
        rv = closedir(dir);
        dir = NULL;
        entry = NULL;
        if (rv < 0) {
            if (result == PLX_OK) {
                result = PLX_ERR_IO;
            }
        }
    }
    return result;
}

plx_sub_id_t plx_subscribe(plx_ctx_t *plx, const char *pattern,
                           plx_cb_t cb, void *ud)
{
    struct sockaddr_un address;
    struct epoll_event event;
    char directory[64];
    char name[64];
    size_t written_size = 0u;
    int written = 0;
    int result = PLX_ERR_INVAL;
    int rv = 0;
    bool topic_valid = false;
    bool cleanup = false;
    bool bound = false;
    bool epoll_added = false;

    if (plx == NULL) {
        goto out;
    }
    if (cb == NULL) {
        goto out;
    }
    if (plx->subscribed == true) {
        goto out;
    }
    topic_valid = plx_is_valid_topic(pattern);
    if (topic_valid != true) {
        goto out;
    }

    rv = plx_ensure_socket(plx);
    if (rv != PLX_OK) {
        result = PLX_ERR_IO;
        goto out;
    }
    cleanup = true;

    rv = plx_build_topic_dir(directory, sizeof(directory), pattern);
    if (rv != PLX_OK) {
        result = rv;
        goto out;
    }
    rv = plx_make_topic_dir(directory);
    if (rv != PLX_OK) {
        result = rv;
        goto out;
    }

    (void)memset(&address, 0, sizeof(address)); /* 返回值仅为目标指针，无需检查 */
    address.sun_family = AF_UNIX;
    written = snprintf(name, sizeof(name), "%ld-%p", (long)getpid(), (void *)plx);
    if (written < 0) {
        result = PLX_ERR_LIMIT;
        goto out;
    }
    written_size = (size_t)written;
    if (written_size >= sizeof(name)) {
        result = PLX_ERR_LIMIT;
        goto out;
    }

    rv = plx_join_path(address.sun_path, sizeof(address.sun_path), directory, name);
    if (rv != PLX_OK) {
        result = rv;
        goto out;
    }

    written = snprintf(plx->endpoint, sizeof(plx->endpoint), "%s", address.sun_path);
    if (written < 0) {
        result = PLX_ERR_LIMIT;
        goto out;
    }
    written_size = (size_t)written;
    if (written_size >= sizeof(plx->endpoint)) {
        result = PLX_ERR_LIMIT;
        goto out;
    }

    rv = bind(plx->fd, (struct sockaddr *)&address, sizeof(address));
    if (rv < 0) {
        result = PLX_ERR_IO;
        goto out;
    }
    bound = true;

    (void)memset(&event, 0, sizeof(event)); /* 返回值仅为目标指针，无需检查 */
    event.events = EPOLLIN;
    event.data.fd = plx->fd;
    rv = epoll_ctl(plx->epoll_fd, EPOLL_CTL_ADD, plx->fd, &event);
    if (rv < 0) {
        result = PLX_ERR_IO;
        goto out;
    }
    epoll_added = true;

    written = snprintf(plx->topic, sizeof(plx->topic), "%s", pattern);
    if (written < 0) {
        result = PLX_ERR_LIMIT;
        goto out;
    }
    written_size = (size_t)written;
    if (written_size >= sizeof(plx->topic)) {
        result = PLX_ERR_LIMIT;
        goto out;
    }

    plx->callback = cb;
    plx->user_data = ud;
    plx->subscribed = true;
    result = 1;
out:
    if (result != 1) {
        if (epoll_added == true) {
            (void)epoll_ctl(plx->epoll_fd, EPOLL_CTL_DEL, plx->fd, NULL);
            /* fd 随后关闭，清理失败不覆盖已经确定的错误码 */
        }
        if (bound == true) {
            (void)unlink(plx->endpoint);
            /* 端点随后关闭，清理失败不覆盖已经确定的错误码 */
        }
        if (cleanup == true) {
            (void)close(plx->fd); /* 订阅失败后重建 socket，关闭失败不覆盖错误码 */
            plx->fd = -1;
            plx->endpoint[0] = '\0';
            plx->topic[0] = '\0';
            plx->callback = NULL;
            plx->user_data = NULL;
            plx->subscribed = false;
        }
    }
    return result;
}

int plx_unsubscribe(plx_ctx_t *plx, plx_sub_id_t id)
{
    int result = PLX_OK;
    int rv = 0;

    if (plx == NULL) {
        result = PLX_ERR_NOTFOUND;
        goto out;
    }
    if (id != 1) {
        result = PLX_ERR_NOTFOUND;
        goto out;
    }
    if (plx->subscribed != true) {
        result = PLX_ERR_NOTFOUND;
        goto out;
    }

    rv = epoll_ctl(plx->epoll_fd, EPOLL_CTL_DEL, plx->fd, NULL);
    if (rv < 0) {
        if (errno != ENOENT) {
            result = PLX_ERR_IO;
        }
    }
    rv = unlink(plx->endpoint);
    if (rv < 0) {
        if (errno != ENOENT) {
            result = PLX_ERR_IO;
        }
    }

    /* close 才真正解除 AF_UNIX bind；下一次发布或订阅会按需新建 socket。 */
    rv = close(plx->fd);
    if (rv < 0) {
        result = PLX_ERR_IO;
    }
    plx->fd = -1;
    plx->topic[0] = '\0';
    plx->endpoint[0] = '\0';
    plx->callback = NULL;
    plx->user_data = NULL;
    plx->subscribed = false;
out:
    return result;
}

int plx_poll(plx_ctx_t *plx, int timeout_ms)
{
    uint8_t frame[PLX_FRAME_SIZE];
    char topic[PLX_MAX_TOPIC + 1u];
    struct epoll_event event;
    plx_msg_t message;
    size_t topic_len = 0u;
    size_t header_len = 0u;
    size_t received_size = 0u;
    size_t payload_len = 0u;
    ssize_t received = 0;
    int ready = 0;
    int result = PLX_OK;
    int cmp_result = 0;

    if (plx == NULL) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    if (plx->subscribed != true) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    if (plx->callback == NULL) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    if (timeout_ms < -1) {
        result = PLX_ERR_INVAL;
        goto out;
    }

    (void)memset(&event, 0, sizeof(event)); /* 返回值仅为目标指针，无需检查 */
    (void)memset(&message, 0, sizeof(message)); /* 返回值仅为目标指针，无需检查 */
    do {
        ready = epoll_wait(plx->epoll_fd, &event, 1, timeout_ms);
    } while ((ready < 0) && (errno == EINTR));
    if (ready < 0) {
        result = PLX_ERR_IO;
        goto out;
    }
    if (ready == 0) {
        result = 0;
        goto out;
    }
    if ((event.events & (EPOLLERR | EPOLLHUP)) != 0u) {
        result = PLX_ERR_IO;
        goto out;
    }

    do {
        received = recv(plx->fd, frame, sizeof(frame), MSG_DONTWAIT);
    } while ((received < 0) && (errno == EINTR));
    if (received < 0) {
        if (errno == EAGAIN) {
            result = 0;
        } else {
            result = PLX_ERR_IO;
        }
        goto out;
    }
    if (received < 1) {
        result = PLX_ERR_PROTO;
        goto out;
    }

    received_size = (size_t)received;
    topic_len = frame[0];
    if (topic_len == 0u) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    if (topic_len > PLX_MAX_TOPIC) {
        result = PLX_ERR_PROTO;
        goto out;
    }
    header_len = 1u + topic_len;
    if (received_size < header_len) {
        result = PLX_ERR_PROTO;
        goto out;
    }

    (void)memcpy(topic, frame + 1u, topic_len); /* 返回值仅为目标指针，无需检查 */
    topic[topic_len] = '\0';
    cmp_result = strcmp(topic, plx->topic);
    if (cmp_result != 0) {
        result = 1;
        goto out;
    }

    payload_len = received_size - header_len;
    message.topic = topic;
    message.data = frame + header_len;
    message.len = payload_len;
    plx->callback(&message, plx->user_data);
    result = 1;
out:
    return result;
}
