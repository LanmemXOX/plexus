/*
 * 创建日期: 2026-11-09
 * 功能: Plexus 最小本机发布/订阅库的本机直接收发实现。
 * 历史:
 *   2026-11-10 按 doc/coding-standards.md 统一命名、声明位置、返回值检查和单一出口。
 *   2026-11-10 按新版规范补充分阶段 goto 清理和公共接口块注释。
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
 * 参数: topic 为已由外层检查过的非空字符串。
 * 返回: 长度在 1..PLX_MAX_TOPIC 时返回 true，否则返回 false。
 */
static bool plx_is_valid_topic(const char *topic)
{
    size_t len = 0u;
    bool valid = false;

    len = strnlen(topic, PLX_MAX_TOPIC + 1u);
    if ((len > 0u) && (len <= PLX_MAX_TOPIC)) {
        valid = true;
    }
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
        goto fcntl_fail;
    }
    goto out;

fcntl_fail:
    (void)close(fd); /* 创建失败后 fd 即将丢弃，关闭失败不影响返回值 */
    fd = -1;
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

    if (plx->fd < 0) {
        fd = plx_create_socket();
        if (fd < 0) {
            result = PLX_ERR_IO;
            goto out;
        }
        plx->fd = fd;
    }
out:
    return result;
}

/*
 * 功能：创建独立上下文。
 * 入参 cfg：配置；NULL 表示默认配置，非 NULL 时 size 必须等于 sizeof(plx_config_t)。
 * 返回值：成功返回上下文指针，失败返回 NULL。
 * 备注：失败时按申请顺序的逆序释放已创建的 epoll 和 socket。
 */
plx_ctx_t *plx_open(const plx_config_t *cfg)
{
    plx_ctx_t *plx = NULL;
    int rv = 0;

    /* 入参检查：失败时尚未申请资源，直接进入返回处理。 */
    if (cfg != NULL) {
        if (cfg->size != sizeof(*cfg)) {
            goto out;
        }
    }

    /* 申请上下文。 */
    plx = calloc(1u, sizeof(*plx));
    if (plx == NULL) {
        goto out;
    }
    plx->fd = -1;
    plx->epoll_fd = -1;

    /* 申请 epoll 实例。 */
    rv = epoll_create1(0);
    if (rv < 0) {
        goto ctx_fail;
    }
    plx->epoll_fd = rv;

    rv = fcntl(plx->epoll_fd, F_SETFD, FD_CLOEXEC);
    if (rv < 0) {
        goto epoll_fail;
    }

    /* 创建发送/订阅共用的 socket。 */
    rv = plx_ensure_socket(plx);
    if (rv != PLX_OK) {
        goto socket_fail;
    }
    goto out;

socket_fail:
    /* 先释放最后申请的 socket，再落入 epoll 清理。 */
    if (plx->fd >= 0) {
        (void)close(plx->fd);
        plx->fd = -1;
    }
    /* fall through */
epoll_fail:
    /* 释放 epoll，再落入上下文清理。 */
    if (plx->epoll_fd >= 0) {
        (void)close(plx->epoll_fd);
        plx->epoll_fd = -1;
    }
    /* fall through */
ctx_fail:
    free(plx);
    plx = NULL;
out:
    return plx;
}

/*
 * 释放当前订阅持有的 epoll 注册、端点和 socket，顺序与申请相反。
 * 参数: plx 为非空且 subscribed 为 true 的上下文。
 * 返回: PLX_OK 或 PLX_ERR_IO。
 */
static int plx_release_subscription(plx_ctx_t *plx)
{
    int result = PLX_OK;
    int rv = 0;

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
    return result;
}

/*
 * 功能：释放上下文及其持有的订阅、socket 和 epoll 资源。
 * 入参 plx：上下文，可以为 NULL。
 * 返回值：无。
 * 备注：若仍有订阅，先尝试退订；清理失败不改变调用方的流程。
 */
void plx_close(plx_ctx_t *plx)
{
    if (plx == NULL) {
        goto out;
    }
    if (plx->subscribed == true) {
        (void)plx_release_subscription(plx); /* 关闭路径继续释放资源，清理失败不阻断 */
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

/*
 * 功能：一步发布原始字节到本机 topic 端点。
 * 入参 plx：上下文，不得为空。
 * 入参 topic：完整 topic，非空且长度不超过 PLX_MAX_TOPIC。
 * 入参 data：payload 起始地址；len 为 0 时可为 NULL。
 * 入参 len：payload 字节数，不得超过 PLX_MAX_PAYLOAD。
 * 返回值：成功返回 PLX_OK；参数非法或发送路径失败返回 PLX_ERR_* 负数错误码。
 * 备注：没有订阅者时仍返回 PLX_OK；目录在本函数末尾统一关闭。
 */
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

    /* 入参检查：失败时尚未持有目录资源，直接进入返回处理。 */
    if (plx == NULL) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    if (topic == NULL) {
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

    /* 创建或复用发送 socket。 */
    rv = plx_ensure_socket(plx);
    if (rv != PLX_OK) {
        result = PLX_ERR_IO;
        goto out;
    }

    /* 组装 [topic 长度][topic][payload] 数据报。 */
    topic_len = strlen(topic);
    header_len = 1u + topic_len;
    frame_len = header_len + len;
    frame[0] = (uint8_t)topic_len;
    (void)memcpy(frame + 1u, topic, topic_len); /* 返回值仅为目标指针，无需检查 */
    if (len > 0u) {
        (void)memcpy(frame + header_len, data, len); /* 返回值仅为目标指针，无需检查 */
    }

    /* 定位 topic 目录；目录不存在等价于当前没有订阅者。 */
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

    /* 逐个端点发送；单个端点失败不阻断其余端点。 */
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
    goto dir_fail;

dir_fail:
    /* 目录是本函数唯一持有的资源，关闭失败不覆盖已确定的错误码。 */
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
out:
    return result;
}

/*
 * 功能：为上下文注册一个订阅。
 * 入参 plx：上下文，不得为空，且当前不得已有订阅。
 * 入参 pattern：完整 topic，非空且长度不超过 PLX_MAX_TOPIC。
 * 入参 cb：消息回调，不得为空。
 * 入参 ud：回调用户数据，可为 NULL，原样传给回调。
 * 返回值：成功返回订阅 ID（当前恒为 1）；失败返回 PLX_ERR_* 负数错误码。
 * 备注：失败时按 epoll 注册、端点文件和 socket 的逆序清理。
 */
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

    /* 入参检查：失败时尚未申请资源，直接进入返回处理。 */
    if (plx == NULL) {
        goto out;
    }
    if (cb == NULL) {
        goto out;
    }
    if (plx->subscribed == true) {
        goto out;
    }
    if (pattern == NULL) {
        goto out;
    }
    topic_valid = plx_is_valid_topic(pattern);
    if (topic_valid != true) {
        goto out;
    }

    /* 申请 socket；此后失败按 socket 阶段清理。 */
    rv = plx_ensure_socket(plx);
    if (rv != PLX_OK) {
        result = PLX_ERR_IO;
        goto out;
    }

    /* 计算并创建 topic 目录。 */
    rv = plx_build_topic_dir(directory, sizeof(directory), pattern);
    if (rv != PLX_OK) {
        result = rv;
        goto socket_fail;
    }
    rv = plx_make_topic_dir(directory);
    if (rv != PLX_OK) {
        result = rv;
        goto socket_fail;
    }

    /* 生成本次订阅的端点路径。 */
    (void)memset(&address, 0, sizeof(address)); /* 返回值仅为目标指针，无需检查 */
    address.sun_family = AF_UNIX;
    written = snprintf(name, sizeof(name), "%ld-%p", (long)getpid(), (void *)plx);
    if (written < 0) {
        result = PLX_ERR_LIMIT;
        goto socket_fail;
    }
    written_size = (size_t)written;
    if (written_size >= sizeof(name)) {
        result = PLX_ERR_LIMIT;
        goto socket_fail;
    }

    rv = plx_join_path(address.sun_path, sizeof(address.sun_path), directory, name);
    if (rv != PLX_OK) {
        result = rv;
        goto socket_fail;
    }

    written = snprintf(plx->endpoint, sizeof(plx->endpoint), "%s", address.sun_path);
    if (written < 0) {
        result = PLX_ERR_LIMIT;
        goto socket_fail;
    }
    written_size = (size_t)written;
    if (written_size >= sizeof(plx->endpoint)) {
        result = PLX_ERR_LIMIT;
        goto socket_fail;
    }

    /* bind 端点；此后失败需要删除端点文件。 */
    rv = bind(plx->fd, (struct sockaddr *)&address, sizeof(address));
    if (rv < 0) {
        result = PLX_ERR_IO;
        goto socket_fail;
    }

    /* 注册 epoll；此后失败需要先撤销 epoll 注册。 */
    (void)memset(&event, 0, sizeof(event)); /* 返回值仅为目标指针，无需检查 */
    event.events = EPOLLIN;
    event.data.fd = plx->fd;
    rv = epoll_ctl(plx->epoll_fd, EPOLL_CTL_ADD, plx->fd, &event);
    if (rv < 0) {
        result = PLX_ERR_IO;
        goto bind_fail;
    }

    /* 保存完整 topic 和回调，成功后直接进入返回处理。 */
    written = snprintf(plx->topic, sizeof(plx->topic), "%s", pattern);
    if (written < 0) {
        result = PLX_ERR_LIMIT;
        goto epoll_fail;
    }
    written_size = (size_t)written;
    if (written_size >= sizeof(plx->topic)) {
        result = PLX_ERR_LIMIT;
        goto epoll_fail;
    }

    plx->callback = cb;
    plx->user_data = ud;
    plx->subscribed = true;
    result = 1;
    goto out;

epoll_fail:
    (void)epoll_ctl(plx->epoll_fd, EPOLL_CTL_DEL, plx->fd, NULL);
    /* epoll 注册已移除，随后落入端点清理 */
    /* fall through */
bind_fail:
    (void)unlink(plx->endpoint);
    /* 端点文件已删除，随后落入 socket 清理 */
    /* fall through */
socket_fail:
    (void)close(plx->fd);
    plx->fd = -1;
    plx->endpoint[0] = '\0';
    plx->topic[0] = '\0';
    plx->callback = NULL;
    plx->user_data = NULL;
    plx->subscribed = false;
out:
    return result;
}

/*
 * 功能：取消当前订阅，清理本机端点并关闭订阅 socket。
 * 入参 plx：上下文，可以为 NULL。
 * 入参 id：plx_subscribe 返回的订阅 ID。
 * 返回值：成功返回 PLX_OK；上下文或 ID 无效返回 PLX_ERR_NOTFOUND；
 *         清理失败返回 PLX_ERR_IO。
 * 备注：清理失败仍继续完成后续释放，避免资源泄漏。
 */
int plx_unsubscribe(plx_ctx_t *plx, plx_sub_id_t id)
{
    int result = PLX_OK;

    /* 入参检查：失败时尚未修改资源状态，直接进入返回处理。 */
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

    result = plx_release_subscription(plx);
out:
    return result;
}

/*
 * 功能：等待并同步处理一个本机订阅事件。
 * 入参 plx：上下文，不得为空且必须已有订阅。
 * 入参 timeout_ms：大于 0 表示等待毫秒数，0 表示立即检查，-1 表示持续等待。
 * 返回值：处理到事件返回 1；超时返回 0；参数或运行错误返回 PLX_ERR_* 负数错误码。
 * 备注：一次调用最多处理一个事件；回调在当前线程内同步执行。
 */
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

    /* 入参检查：失败时尚未产生资源，直接进入返回处理。 */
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

    /* 等待可读事件；被信号打断时重试。 */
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

    /* 读取一个数据报；被信号打断时重试。 */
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

    /* 解析并校验帧长度，再与当前订阅 topic 精确匹配。 */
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
