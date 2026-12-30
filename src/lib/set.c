/* SET control requests. Only a publisher waits for other processes.
 * A private reply socket keeps a late result out of the next control RPC. */
#define _GNU_SOURCE
#include "internal.h"

#include <errno.h>
#include <poll.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

static ssize_t plx_set_send(int fd, plxd_set_request_t *request, int receipt)
{
    union { struct cmsghdr align; char bytes[CMSG_SPACE(sizeof(int))]; } control = {0};
    struct iovec iov = {request, PLXD_SET_REQUEST_SIZE + request->len};
    struct msghdr msg = {0};
    struct cmsghdr *cmsg;
    ssize_t rv;

    request->magic = PLXD_SET_MAGIC;
    request->version = PLX_SHM_PROTOCOL_VERSION;
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1u;
    if (receipt >= 0) {
        msg.msg_control = control.bytes;
        msg.msg_controllen = sizeof(control.bytes);
        cmsg = CMSG_FIRSTHDR(&msg);
        cmsg->cmsg_level = SOL_SOCKET;
        cmsg->cmsg_type = SCM_RIGHTS;
        cmsg->cmsg_len = CMSG_LEN(sizeof(receipt));
        memcpy(CMSG_DATA(cmsg), &receipt, sizeof(receipt));
    }
    do {
        rv = sendmsg(fd, &msg, MSG_NOSIGNAL | MSG_DONTWAIT);
    } while (rv < 0 && errno == EINTR);
    return rv;
}

/* SUB_ADD/REMOVE, READ and ACK all serialize with the daemon's subscriber snapshot. */
int plx_set_control(plx_shm_state_t *state, plxd_set_request_t *request, plxd_set_reply_t *reply)
{
    ssize_t rv;
    int result = PLX_ERR_PROTO;

    if (state->invalid) {
        goto out;
    }
    rv = plx_set_send(state->control_fd, request, -1);
    if (rv == (ssize_t)PLXD_SET_REQUEST_SIZE) {
        do {
            rv = recv(state->control_fd, reply, sizeof(*reply), MSG_TRUNC);
        } while (rv < 0 && errno == EINTR);
        if (rv >= (ssize_t)PLXD_SET_REPLY_SIZE && reply->len <= PLX_MAX_PAYLOAD &&
            (size_t)rv == PLXD_SET_REPLY_SIZE + reply->len && reply->status <= 0) {
            result = reply->status;
            goto out;
        }
    }
    state->invalid = true;
    (void)shutdown(state->control_fd, SHUT_RDWR);
out:
    return result;
}

int plx_set_submit(plx_shm_state_t *state, plxd_set_request_t *request, int timeout_ms)
{
    int pair[2] = {-1, -1};
    struct pollfd fd = {-1, POLLIN, 0};
    struct timespec remaining;
    uint64_t now, delta;
    int32_t status;
    int rv, result = PLX_ERR_IO;

    now = plx_now_ns();
    if (!now || socketpair(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0, pair) < 0) {
        goto out;
    }
    request->deadline_ns = now + (uint64_t)timeout_ms * 1000000u;
    if (plx_set_send(state->control_fd, request, pair[1]) !=
        (ssize_t)(PLXD_SET_REQUEST_SIZE + request->len)) {
        goto out;
    }
    (void)close(pair[1]);
    pair[1] = -1;
    fd.fd = pair[0];
    for (;;) {
        now = plx_now_ns();
        if (!now || now >= request->deadline_ns) {
            result = PLX_ERR_TIMEOUT;
            break;
        }
        delta = request->deadline_ns - now;
        remaining.tv_sec = (time_t)(delta / 1000000000u);
        remaining.tv_nsec = (long)(delta % 1000000000u);
        rv = ppoll(&fd, 1, &remaining, NULL);
        if (rv < 0 && errno == EINTR) {
            continue;
        }
        if (!rv) {
            result = PLX_ERR_TIMEOUT;
        } else if (rv > 0 && recv(fd.fd, &status, sizeof(status), MSG_TRUNC | MSG_DONTWAIT) ==
                   (ssize_t)sizeof(status) && status <= 0) {
            result = status;
        }
        break;
    }
out:
    if (pair[0] >= 0) {
        (void)close(pair[0]);
    }
    if (pair[1] >= 0) {
        (void)close(pair[1]);
    }
    return result;
}
