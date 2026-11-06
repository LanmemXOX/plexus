#include <plexus/plexus.h>

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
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

#define PLX_FRAME_SIZE (1u + PLX_MAX_TOPIC + PLX_MAX_PAYLOAD)

struct plx_ctx {
    int fd;
    int epoll_fd;
    int subscribed;
    char topic[PLX_MAX_TOPIC + 1u];
    char endpoint[sizeof(((struct sockaddr_un *)0)->sun_path)];
    plx_cb_t callback;
    void *user_data;
};

static int valid_topic(const char *topic)
{
    size_t len = topic == NULL ? 0u : strnlen(topic, PLX_MAX_TOPIC + 1u);
    return len > 0u && len <= PLX_MAX_TOPIC;
}

/* 目录只用于发现本机端点，不注册进程；报文仍携带完整 topic 防止哈希碰撞。 */
static int topic_dir(char *out, size_t out_size, const char *topic)
{
    uint64_t hash = UINT64_C(14695981039346656037);
    const unsigned char *p = (const unsigned char *)topic;
    int written;

    while (*p != '\0') {
        hash ^= *p++;
        hash *= UINT64_C(1099511628211);
    }
    written = snprintf(out, out_size, "/tmp/plx-%lu/%016" PRIx64,
                       (unsigned long)getuid(), hash);
    return written >= 0 && (size_t)written < out_size ? PLX_OK : PLX_ERR_LIMIT;
}

static int make_topic_dir(const char *directory)
{
    char root[40];

    (void)snprintf(root, sizeof(root), "/tmp/plx-%lu", (unsigned long)getuid());
    if (mkdir(root, 0700) < 0 && errno != EEXIST) {
        return PLX_ERR_IO;
    }
    if (mkdir(directory, 0700) < 0 && errno != EEXIST) {
        return PLX_ERR_IO;
    }
    return PLX_OK;
}

static int join_path(char *out, size_t out_size,
                     const char *directory, const char *name)
{
    int written = snprintf(out, out_size, "%s/%s", directory, name);
    return written >= 0 && (size_t)written < out_size ? PLX_OK : PLX_ERR_LIMIT;
}

static int create_socket(void)
{
    int fd = socket(AF_UNIX, SOCK_DGRAM, 0);

    if (fd >= 0 && fcntl(fd, F_SETFD, FD_CLOEXEC) < 0) {
        (void)close(fd);
        return -1;
    }
    return fd;
}

static int ensure_socket(plx_ctx_t *plx)
{
    if (plx->fd < 0) {
        plx->fd = create_socket();
    }
    return plx->fd >= 0 ? PLX_OK : PLX_ERR_IO;
}

plx_ctx_t *plx_open(const plx_config_t *cfg)
{
    plx_ctx_t *plx;

    if (cfg != NULL && cfg->size != sizeof(*cfg)) {
        return NULL;
    }
    plx = calloc(1u, sizeof(*plx));
    if (plx == NULL) {
        return NULL;
    }
    plx->fd = -1;
    plx->epoll_fd = epoll_create1(0);
    if (plx->epoll_fd < 0 ||
        fcntl(plx->epoll_fd, F_SETFD, FD_CLOEXEC) < 0 ||
        ensure_socket(plx) != PLX_OK) {
        plx_close(plx);
        return NULL;
    }
    return plx;
}

void plx_close(plx_ctx_t *plx)
{
    if (plx == NULL) {
        return;
    }
    if (plx->subscribed) {
        (void)plx_unsubscribe(plx, 1);
    }
    if (plx->fd >= 0) {
        (void)close(plx->fd);
    }
    if (plx->epoll_fd >= 0) {
        (void)close(plx->epoll_fd);
    }
    free(plx);
}

int plx_pub(plx_ctx_t *plx, const char *topic, const void *data, size_t len)
{
    unsigned char frame[PLX_FRAME_SIZE];
    char directory[64];
    DIR *dir;
    struct dirent *entry;
    size_t topic_len;
    int result = PLX_OK;

    if (plx == NULL || !valid_topic(topic) ||
        len > PLX_MAX_PAYLOAD || (len > 0u && data == NULL)) {
        return PLX_ERR_INVAL;
    }
    if (ensure_socket(plx) != PLX_OK) {
        return PLX_ERR_IO;
    }
    topic_len = strlen(topic);
    frame[0] = (unsigned char)topic_len;
    memcpy(frame + 1u, topic, topic_len);
    if (len > 0u) {
        memcpy(frame + 1u + topic_len, data, len);
    }
    result = topic_dir(directory, sizeof(directory), topic);
    if (result != PLX_OK) {
        return result;
    }

    dir = opendir(directory);
    if (dir == NULL) {
        return errno == ENOENT ? PLX_OK : PLX_ERR_IO;
    }
    for (;;) {
        struct sockaddr_un address;
        ssize_t written;
        int path_status;

        errno = 0;
        entry = readdir(dir);
        if (entry == NULL) {
            if (errno != 0 && result == PLX_OK) {
                result = PLX_ERR_IO;
            }
            break;
        }
        if (strcmp(entry->d_name, ".") == 0 ||
            strcmp(entry->d_name, "..") == 0) {
            continue;
        }
        memset(&address, 0, sizeof(address));
        address.sun_family = AF_UNIX;
        path_status = join_path(address.sun_path, sizeof(address.sun_path),
                                directory, entry->d_name);
        if (path_status != PLX_OK) {
            if (result == PLX_OK) {
                result = path_status;
            }
            continue;
        }
        written = sendto(plx->fd, frame, 1u + topic_len + len, MSG_NOSIGNAL,
                         (struct sockaddr *)&address, sizeof(address));
        if (written < 0 && errno != ENOENT && errno != ECONNREFUSED &&
            result == PLX_OK) {
            result = PLX_ERR_IO;
        }
    }
    if (closedir(dir) < 0 && result == PLX_OK) {
        result = PLX_ERR_IO;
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
    int result;

    if (plx == NULL || cb == NULL || plx->subscribed || !valid_topic(pattern)) {
        return PLX_ERR_INVAL;
    }
    if (ensure_socket(plx) != PLX_OK) {
        return PLX_ERR_IO;
    }
    result = topic_dir(directory, sizeof(directory), pattern);
    if (result == PLX_OK) {
        result = make_topic_dir(directory);
    }
    if (result != PLX_OK) {
        return result;
    }

    memset(&address, 0, sizeof(address));
    address.sun_family = AF_UNIX;
    (void)snprintf(name, sizeof(name), "%ld-%p", (long)getpid(), (void *)plx);
    result = join_path(address.sun_path, sizeof(address.sun_path), directory, name);
    if (result != PLX_OK) {
        return result;
    }
    if (bind(plx->fd, (struct sockaddr *)&address, sizeof(address)) < 0) {
        (void)close(plx->fd);
        plx->fd = -1;
        return PLX_ERR_IO;
    }

    memset(&event, 0, sizeof(event));
    event.events = EPOLLIN;
    event.data.fd = plx->fd;
    if (epoll_ctl(plx->epoll_fd, EPOLL_CTL_ADD, plx->fd, &event) < 0) {
        (void)unlink(address.sun_path);
        (void)close(plx->fd);
        plx->fd = -1;
        return PLX_ERR_IO;
    }
    strcpy(plx->topic, pattern);
    strcpy(plx->endpoint, address.sun_path);
    plx->callback = cb;
    plx->user_data = ud;
    plx->subscribed = 1;
    return 1;
}

int plx_unsubscribe(plx_ctx_t *plx, plx_sub_id_t id)
{
    int result = PLX_OK;

    if (plx == NULL || id != 1 || !plx->subscribed) {
        return PLX_ERR_NOTFOUND;
    }
    if (epoll_ctl(plx->epoll_fd, EPOLL_CTL_DEL, plx->fd, NULL) < 0 &&
        errno != ENOENT) {
        result = PLX_ERR_IO;
    }
    if (unlink(plx->endpoint) < 0 && errno != ENOENT) {
        result = PLX_ERR_IO;
    }
    if (result != PLX_OK) {
        return result;
    }

    /* close 才真正解除 AF_UNIX bind；下一次发布或订阅会按需新建 socket。 */
    (void)close(plx->fd);
    plx->fd = -1;
    plx->endpoint[0] = '\0';
    plx->callback = NULL;
    plx->user_data = NULL;
    plx->subscribed = 0;
    return PLX_OK;
}

int plx_poll(plx_ctx_t *plx, int timeout_ms)
{
    struct epoll_event event;
    unsigned char frame[PLX_FRAME_SIZE];
    char topic[PLX_MAX_TOPIC + 1u];
    plx_msg_t message;
    size_t topic_len;
    ssize_t received;
    int ready;

    if (plx == NULL || !plx->subscribed || timeout_ms < -1) {
        return PLX_ERR_INVAL;
    }
    do {
        ready = epoll_wait(plx->epoll_fd, &event, 1, timeout_ms);
    } while (ready < 0 && errno == EINTR);
    if (ready < 0) {
        return PLX_ERR_IO;
    }
    if (ready == 0) {
        return 0;
    }
    if ((event.events & (EPOLLERR | EPOLLHUP)) != 0u) {
        return PLX_ERR_IO;
    }

    do {
        received = recv(plx->fd, frame, sizeof(frame), MSG_DONTWAIT);
    } while (received < 0 && errno == EINTR);
    if (received < 0) {
        return errno == EAGAIN || errno == EWOULDBLOCK ? 0 : PLX_ERR_IO;
    }
    if (received < 1) {
        return PLX_ERR_PROTO;
    }
    topic_len = frame[0];
    if (topic_len == 0u || topic_len > PLX_MAX_TOPIC ||
        (size_t)received < 1u + topic_len) {
        return PLX_ERR_PROTO;
    }
    memcpy(topic, frame + 1u, topic_len);
    topic[topic_len] = '\0';
    if (strcmp(topic, plx->topic) != 0) {
        return 1;
    }

    message.topic = topic;
    message.data = frame + 1u + topic_len;
    message.len = (size_t)received - 1u - topic_len;
    plx->callback(&message, plx->user_data);
    return 1;
}
