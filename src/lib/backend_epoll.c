/*
 * 创建日期: 2026-11-11
 * 功能: Plexus lib 的 epoll 本机数据报后端。
 * 历史:
 *   2026-11-11 从公共实现拆分为默认可选后端，保持阻塞发布语义。
 */

#define _GNU_SOURCE 1

#include "internal.h"

#if PLX_BACKEND == PLX_BACKEND_EPOLL

#include <errno.h>
#include <limits.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <time.h>
#include <unistd.h>

typedef struct plx_epoll_state_s {
    int epoll_fd;
} plx_epoll_state_t;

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
    state->epoll_fd = epoll_create1(EPOLL_CLOEXEC);
    if (state->epoll_fd < 0) {
        result = PLX_ERR_IO;
        goto state_fail;
    }
    plx->backend_state = state;
    goto out;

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
 * 功能：把订阅 socket 加入 epoll 可读事件集合。
 * 入参 plx：已绑定 AF_UNIX 地址的上下文。
 * 返回值：成功返回 PLX_OK；epoll_ctl 失败返回 PLX_ERR_IO。
 * 备注：只监听 EPOLLIN，并同时检查错误和挂断标志。
 */
int plx_backend_subscribe(plx_ctx_t *plx)
{
    plx_epoll_state_t *state = plx->backend_state;
    struct epoll_event event;
    int rv = 0;
    int result = PLX_OK;

    (void)memset(&event, 0, sizeof(event)); /* 返回值仅为目标地址，无需处理。 */
    event.events = EPOLLIN;
    event.data.fd = plx->fd;
    rv = epoll_ctl(state->epoll_fd, EPOLL_CTL_ADD, plx->fd, &event);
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
int plx_backend_unsubscribe(plx_ctx_t *plx)
{
    plx_epoll_state_t *state = plx->backend_state;
    int rv = 0;
    int result = PLX_OK;

    rv = epoll_ctl(state->epoll_fd, EPOLL_CTL_DEL, plx->fd, NULL);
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
int plx_backend_send(plx_ctx_t *plx, const struct sockaddr_un *address,
                     const uint8_t *frame, size_t frame_len)
{
    ssize_t sent = -1;
    int saved_errno = 0;
    int result = PLX_OK;

    do {
        sent = sendto(plx->fd, frame, frame_len, MSG_NOSIGNAL | MSG_DONTWAIT,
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
            do {
                received = recvmmsg(plx->fd, messages, 8u,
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

#endif /* PLX_BACKEND == PLX_BACKEND_EPOLL */
