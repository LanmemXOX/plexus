/* SET_BEGIN is a one-way send. Only a previous outstanding delivery can
 * block a writer. Every writer of the same topic shares one futex word. */
#define _GNU_SOURCE
#include "internal.h"

#include <errno.h>
#include <limits.h>
#include <linux/futex.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

static int plx_set_send(int fd, plxd_set_request_t *request)
{
    size_t size = PLXD_SET_REQUEST_SIZE;
    int flags = MSG_NOSIGNAL | (request->op == PLXD_SET_BEGIN ? MSG_DONTWAIT : 0);
    ssize_t rv;
    int result = PLX_OK;

    request->magic = PLXD_SET_MAGIC;
    request->version = PLX_SHM_PROTOCOL_VERSION;
    do {
        rv = send(fd, request, size, flags);
    } while (rv < 0 && errno == EINTR);
    if (rv != (ssize_t)size) {
        result = rv < 0 && (errno == EAGAIN || errno == EWOULDBLOCK) ? PLX_ERR_BUSY : PLX_ERR_IO;
    }
    return result;
}

/* SUB_ADD/REMOVE, READ and ACK still have synchronous control replies. */
int plx_set_control(plx_shm_state_t *state, plxd_set_request_t *request, plxd_set_reply_t *reply)
{
    ssize_t rv;
    int result = PLX_ERR_PROTO;

    if (state->invalid) {
        goto out;
    }
    if (plx_set_send(state->control_fd, request) == PLX_OK) {
        do {
            rv = recv(state->control_fd, reply, sizeof(*reply), MSG_TRUNC);
        } while (rv < 0 && errno == EINTR);
        if (rv >= (ssize_t)PLXD_SET_REPLY_SIZE && reply->len <= PLX_MAX_PAYLOAD &&
            (size_t)rv == PLXD_SET_REPLY_SIZE + reply->len && reply->status <= 0) {
            result = reply->status;
            goto out;
        }
    }
    plx_backend_invalidate(state);
out:
    return result;
}

void plx_set_complete(plx_meta_t *meta, int status)
{
    atomic_store(&meta->set_state, status);
    (void)syscall(SYS_futex, &meta->set_state, FUTEX_WAKE, INT_MAX, NULL, NULL, 0);
}

/* Never send a timed-out request. An accepted message has no caller deadline.
 * A null request waits for the topic to drain without reserving it. */
int plx_set_submit(plx_shm_state_t *state, plx_meta_t *meta, plxd_set_request_t *request,
                   plx_set_slot_t *slot, const void *data, int timeout_ms)
{
    uint64_t until = 0u, now;
    struct timespec deadline;
    int32_t current, owner = (int32_t)state->connection_id + 1;
    int result = PLX_ERR_BUSY;
    long rv;

    for (;;) {
        current = atomic_load(&meta->set_state);
        if (until && plx_now_ns() >= until) {
            result = PLX_ERR_TIMEOUT;
            break;
        }
        if (current <= 0) {
            if (!request) {
                result = current;
                break;
            }
            if (!atomic_compare_exchange_strong(&meta->set_state, &current, owner)) {
                continue;
            }
            request->members = atomic_load(&meta->set_members);
            if (PLXD_SET_REMOTE(request->members) && request->len > PLX_SET_REMOTE_MAX) {
                result = PLX_ERR_LIMIT;
            } else {
                /* The same CAS protects the payload across publishers. Publish
                 * its length before sending the fixed-size control record. */
                if (request->len) {
                    memcpy(slot->data, data, request->len);
                }
                atomic_store(&slot->len, request->len);
                if (!PLXD_SET_LOCAL(request->members) && !PLXD_SET_REMOTE(request->members)) {
                    plx_set_complete(meta, PLX_OK);
                    result = PLX_OK;
                } else {
                    result = plx_set_send(state->control_fd, request);
                    if (result == PLX_ERR_IO) {
                        /* The daemon reclaims the reservation on disconnect.
                         * The old connection ID may already have been reused. */
                        plx_backend_invalidate(state);
                        break;
                    }
                }
            }
            if (result != PLX_OK) {
                plx_set_complete(meta, current);
            }
            break;
        }
        if (!timeout_ms) {
            break;
        }
        if (!until) {
            now = plx_now_ns();
            if (!now) {
                result = PLX_ERR_IO;
                break;
            }
            until = now + (uint64_t)timeout_ms * 1000000u;
            deadline.tv_sec = (time_t)(until / 1000000000u);
            deadline.tv_nsec = (long)(until % 1000000000u);
        }
        rv = syscall(SYS_futex, &meta->set_state, FUTEX_WAIT_BITSET, current,
                     &deadline, NULL, FUTEX_BITSET_MATCH_ANY);
        if (rv < 0 && errno != EAGAIN && errno != EINTR) {
            result = errno == ETIMEDOUT ? PLX_ERR_TIMEOUT : PLX_ERR_IO;
            break;
        }
    }
    return result;
}
