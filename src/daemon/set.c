/* One lock serializes changes to subscriptions, SET snapshots and completion.
 * No callback, blocking I/O or network transmission runs under this lock. */
#define _GNU_SOURCE
#include "lib/internal.h"
#include "set.h"

#include <limits.h>
#include <linux/futex.h>
#include <pthread.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <unistd.h>

#define PLXD_INBOX_DEPTH 16u
#define PLXD_NO_CLIENT PLX_SHM_MAX_CONNECTIONS
#define SUB_BIT(i) (UINT64_C(1) << (i))
#define CLIENT_BIT(i) SUB_BIT((i) % 64u)

/* The list is ordered by acceptance. Each subscriber consumes its own FIFO. */
typedef struct plxd_delivery_s {
    struct plxd_delivery_s *next;
    uint64_t id, deadline_ns, targets;
    uint64_t pending[PLX_SHM_MAX_CONNECTIONS];
    unsigned client, index, route, remaining;
    int receipt, status;
    size_t len;
    uint8_t data[];
} plxd_delivery_t;

struct plxd_sets_s {
    pthread_mutex_t lock;
    plx_meta_t *meta;
    uint32_t slots[PLX_SHM_MAX_CONNECTIONS][PLX_MAX_SUBSCRIPTIONS]; /* index + 1 */
    uint32_t imports[PLXD_IDS + 1u];
    uint64_t filters[PLXD_IDS + 1u];
    uint64_t serial;
    plxd_delivery_t *head;
    plxd_delivery_t *out[PLXD_IDS + 1u];
    _Atomic uint64_t active, fresh;
    uint64_t accepted, delivered, abandoned;
    int event;
};

plxd_sets_t *plxd_sets_open(plx_meta_t *meta)
{
    plxd_sets_t *s = calloc(1u, sizeof(*s));

    if (s != NULL) {
        s->meta = meta;
        atomic_init(&s->active, 0u);
        atomic_init(&s->fresh, 0u);
        s->event = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
        if (s->event < 0 || pthread_mutex_init(&s->lock, NULL) != 0) {
            if (s->event >= 0) {
                (void)close(s->event);
            }
            free(s);
            s = NULL;
        }
    }
    return s;
}

static void plxd_receipt(int fd, int32_t status)
{
    if (fd >= 0) {
        (void)send(fd, &status, sizeof(status), MSG_NOSIGNAL | MSG_DONTWAIT);
        (void)close(fd);
    }
}

/* Recompute just one connection bit, including later deliveries already queued. */
static void plxd_refresh_pending(plxd_sets_t *s, unsigned index, unsigned client)
{
    plxd_delivery_t *d;
    _Atomic uint64_t *word = &s->meta[index].set_pending[client / 64u];

    for (d = s->head; d != NULL; d = d->next) {
        if (d->index == index && d->pending[client]) {
            break;
        }
    }
    if (d == NULL) {
        (void)atomic_fetch_and(word, ~CLIENT_BIT(client));
    }
}

static void plxd_finish(plxd_sets_t *s, plxd_delivery_t **link, int status)
{
    plxd_delivery_t *d = *link;
    unsigned client;

    *link = d->next;
    if (d->route && s->out[d->route] == d) {
        s->out[d->route] = NULL;
        (void)atomic_fetch_and(&s->active, ~PLXD_BIT(d->route));
    }
    for (client = 0u; client < PLX_SHM_MAX_CONNECTIONS; client++) {
        if (d->pending[client]) {
            plxd_refresh_pending(s, d->index, client);
        }
    }
    if (d->receipt < 0) {
        if (status == PLX_OK) {
            s->delivered++;
        } else {
            s->abandoned++;
        }
    }
    plxd_receipt(d->receipt, status);
    free(d);
}

/* Caller holds lock. Remote inbox entries have no source deadline. */
static int plxd_collect(plxd_sets_t *s)
{
    plxd_delivery_t **link = &s->head;
    plxd_delivery_t *d;
    uint64_t now = plx_now_ns(), delay = 250u;

    while ((d = *link) != NULL) {
        if (d->route && !d->targets && s->out[d->route] == d) {
            s->out[d->route] = NULL;
            (void)atomic_fetch_and(&s->active, ~PLXD_BIT(d->route));
        }
        if (d->deadline_ns && now >= d->deadline_ns) {
            plxd_finish(s, link, PLX_ERR_TIMEOUT);
        } else if (!d->remaining && !d->targets) {
            plxd_finish(s, link, d->status);
        } else {
            if (d->deadline_ns && (d->deadline_ns - now) / 1000000u < delay) {
                delay = (d->deadline_ns - now + 999999u) / 1000000u;
            }
            link = &d->next;
        }
    }
    return (int)delay;
}

int plxd_sets_expire(plxd_sets_t *s)
{
    int timeout;

    (void)pthread_mutex_lock(&s->lock);
    timeout = plxd_collect(s);
    (void)pthread_mutex_unlock(&s->lock);
    return timeout;
}

void plxd_sets_close(plxd_sets_t *s)
{
    if (s != NULL) {
        while (s->head) {
            plxd_finish(s, &s->head, PLX_ERR_DELIVERY);
        }
        plxd_sets_report(s);
        (void)close(s->event);
        (void)pthread_mutex_destroy(&s->lock);
        free(s);
    }
}

/* A slot cannot be reused until every outstanding delivery has dropped it. */
static void plxd_drop_slot(plxd_sets_t *s, unsigned client, unsigned slot)
{
    unsigned index = s->slots[client][slot] - 1u;
    unsigned i;
    plxd_delivery_t *d;

    s->slots[client][slot] = 0u;
    for (d = s->head; d; d = d->next) {
        if (d->index == index && (d->pending[client] & SUB_BIT(slot))) {
            d->pending[client] &= ~SUB_BIT(slot);
            d->remaining--;
            d->status = PLX_ERR_DELIVERY;
        }
    }
    plxd_refresh_pending(s, index, client);
    for (i = 0u; i < PLX_MAX_SUBSCRIPTIONS; i++) {
        if (s->slots[client][i] == index + 1u) {
            break;
        }
    }
    if (i == PLX_MAX_SUBSCRIPTIONS) {
        (void)atomic_fetch_and(&s->meta[index].subscribers[client / 64u], ~CLIENT_BIT(client));
    }
}

void plxd_sets_leave(plxd_sets_t *s, unsigned client)
{
    plxd_delivery_t **link;
    unsigned slot;

    (void)pthread_mutex_lock(&s->lock);
    for (slot = 0u; slot < PLX_MAX_SUBSCRIPTIONS; slot++) {
        if (s->slots[client][slot]) {
            plxd_drop_slot(s, client, slot);
        }
    }
    link = &s->head;
    while (*link) {
        if ((*link)->client == client) {
            plxd_finish(s, link, PLX_ERR_DELIVERY);
        } else {
            link = &(*link)->next;
        }
    }
    (void)plxd_collect(s);
    (void)pthread_mutex_unlock(&s->lock);
}

static int plxd_enqueue(plxd_sets_t *s, unsigned index, unsigned publisher, unsigned route,
                        int receipt, uint64_t deadline, const uint8_t *data, size_t len)
{
    plxd_delivery_t **tail = &s->head;
    plxd_delivery_t *d = NULL;
    plx_meta_t *meta = &s->meta[index];
    unsigned client, slot, peer, depth = 0u;
    uint64_t targets = 0u;
    int result = PLX_ERR_BUSY;

    while (*tail) {
        if ((*tail)->index == index) {
            depth++;
            if (receipt >= 0 || depth >= PLXD_INBOX_DEPTH) {
                goto out;
            }
        }
        tail = &(*tail)->next;
    }
    if (route) {
        PLXD_EACH(peer) {
            if (s->filters[peer] & PLXD_BIT(route)) {
                targets |= PLXD_BIT(peer);
            }
        }
        if (targets && len > PLX_SET_REMOTE_MAX) {
            result = PLX_ERR_LIMIT;
            goto out;
        }
    }
    d = calloc(1u, sizeof(*d) + len);
    if (!d) {
        result = PLX_ERR_NOMEM;
        goto out;
    }
    for (client = 0u; client < PLX_SHM_MAX_CONNECTIONS; client++) {
        if (!(atomic_load(&meta->subscribers[client / 64u]) & CLIENT_BIT(client))) {
            continue;
        }
        if (client == publisher) {
            goto out; /* A blocking publisher cannot also poll its own subscription. */
        }
        for (slot = 0u; slot < PLX_MAX_SUBSCRIPTIONS; slot++) {
            if (s->slots[client][slot] == index + 1u) {
                d->pending[client] |= SUB_BIT(slot);
                d->remaining++;
            }
        }
    }
    if (!d->remaining && !targets) {
        result = PLX_ERR_NOTFOUND;
        goto out;
    }
    d->id = ++s->serial;
    d->client = publisher;
    d->index = index;
    d->route = route;
    d->receipt = receipt;
    d->deadline_ns = deadline;
    d->targets = targets;
    d->len = len;
    memcpy(d->data, data, len);
    *tail = d;
    if (targets) {
        s->out[route] = d;
        (void)atomic_fetch_or(&s->active, PLXD_BIT(route));
        (void)atomic_fetch_or(&s->fresh, PLXD_BIT(route));
        (void)eventfd_write(s->event, 1u);
    }
    if (d->remaining) {
        for (client = 0u; client < PLX_SHM_MAX_CONNECTIONS; client++) {
            if (d->pending[client]) {
                (void)atomic_fetch_or(&meta->set_pending[client / 64u], CLIENT_BIT(client));
            }
        }
        (void)atomic_fetch_add(&meta->doorbell, 1u);
        if (plx_shm_has_waiters(meta)) {
            (void)syscall(SYS_futex, &meta->doorbell, FUTEX_WAKE, INT_MAX, NULL, NULL, 0);
        }
    }
    d = NULL;
    result = PLX_OK;
out:
    free(d);
    return result;
}

static int plxd_subscription(plxd_sets_t *s, unsigned client, const plxd_set_request_t *r,
                             plxd_set_reply_t *reply)
{
    plxd_delivery_t *d;
    unsigned slot = r->slot;
    int result = PLX_ERR_NOTFOUND;

    if (r->op == PLXD_SUB_ADD) {
        result = PLX_ERR_LIMIT;
        for (slot = 0u; slot < PLX_MAX_SUBSCRIPTIONS; slot++) {
            if (!s->slots[client][slot]) {
                s->slots[client][slot] = r->index + 1u;
                (void)atomic_fetch_or(&s->meta[r->index].subscribers[client / 64u], CLIENT_BIT(client));
                reply->id = slot;
                result = PLX_OK;
                break;
            }
        }
    } else if (slot >= PLX_MAX_SUBSCRIPTIONS || s->slots[client][slot] != r->index + 1u) {
        result = PLX_ERR_INVAL;
    } else if (r->op == PLXD_SUB_REMOVE) {
        plxd_drop_slot(s, client, slot);
        result = PLX_OK;
    } else if (r->op == PLXD_SET_READ || r->op == PLXD_SET_ACK) {
        for (d = s->head; d; d = d->next) {
            if (d->index != r->index || !(d->pending[client] & SUB_BIT(slot))) {
                continue;
            }
            if (r->op == PLXD_SET_READ) {
                reply->id = d->id;
                reply->len = (uint32_t)d->len;
                memcpy(reply->data, d->data, d->len);
                result = PLX_OK;
            } else if (r->id == d->id) {
                d->pending[client] &= ~SUB_BIT(slot);
                d->remaining--;
                plxd_refresh_pending(s, r->index, client);
                result = PLX_OK;
            }
            break;
        }
    } else {
        result = PLX_ERR_INVAL;
    }
    return result;
}

bool plxd_sets_request(plxd_sets_t *s, const plxd_set_request_t *r, unsigned client,
                       int fd, int receipt, int route)
{
    plxd_set_reply_t reply = {0};
    int result = PLX_ERR_INVAL;
    bool keep = true;

    (void)pthread_mutex_lock(&s->lock);
    (void)plxd_collect(s);
    if (receipt >= 0) {
        if (route >= 0) {
            result = r->deadline_ns <= plx_now_ns() ? PLX_ERR_TIMEOUT :
                     plxd_enqueue(s, r->index, client, (unsigned)route, receipt, r->deadline_ns, r->data, r->len);
        }
        if (result != PLX_OK) {
            plxd_receipt(receipt, result);
        }
    } else {
        reply.status = plxd_subscription(s, client, r, &reply);
        (void)plxd_collect(s);
    }
    (void)pthread_mutex_unlock(&s->lock);
    if (receipt < 0) {
        keep = send(fd, &reply, PLXD_SET_REPLY_SIZE + reply.len, MSG_NOSIGNAL | MSG_DONTWAIT) ==
               (ssize_t)(PLXD_SET_REPLY_SIZE + reply.len);
    }
    return keep;
}

void plxd_sets_bind(plxd_sets_t *s, unsigned route, uint32_t index)
{
    (void)pthread_mutex_lock(&s->lock);
    s->imports[route] = index + 1u;
    (void)pthread_mutex_unlock(&s->lock);
}

int plxd_sets_take(plxd_sets_t *s, unsigned route, const uint8_t *data, size_t len)
{
    int result = PLX_ERR_NOTFOUND;

    (void)pthread_mutex_lock(&s->lock);
    if (s->imports[route]) {
        result = plxd_enqueue(s, s->imports[route] - 1u, PLXD_NO_CLIENT, 0u, -1, 0u, data, len);
        if (result == PLX_OK) {
            s->accepted++;
        }
    }
    (void)pthread_mutex_unlock(&s->lock);
    return result;
}

void plxd_sets_filter(plxd_sets_t *s, unsigned peer, uint64_t filter, bool offline)
{
    plxd_delivery_t *d;

    (void)pthread_mutex_lock(&s->lock);
    s->filters[peer] = filter;
    if (offline) {
        for (d = s->head; d; d = d->next) {
            if (d->targets & PLXD_BIT(peer)) {
                d->targets &= ~PLXD_BIT(peer);
                d->status = PLX_ERR_DELIVERY;
            }
        }
        (void)plxd_collect(s);
    }
    (void)pthread_mutex_unlock(&s->lock);
}

int plxd_sets_fd(const plxd_sets_t *s)
{
    return s->event;
}

uint64_t plxd_sets_active(const plxd_sets_t *s)
{
    return atomic_load(&s->active);
}

/* UDP also needs an eventfd to interrupt ppoll. The busy-polling PMD
 * observes new operations without a syscall in its idle loop. */
uint64_t plxd_sets_fresh(plxd_sets_t *s)
{
    return atomic_load(&s->fresh) ? atomic_exchange(&s->fresh, 0u) : 0u;
}

void plxd_sets_report(plxd_sets_t *s)
{
    uint64_t accepted, delivered, abandoned;

    (void)pthread_mutex_lock(&s->lock);
    accepted = s->accepted;
    delivered = s->delivered;
    abandoned = s->abandoned;
    (void)pthread_mutex_unlock(&s->lock);
    if (accepted) {
        fprintf(stderr, "plexusd: SET accepted=%" PRIu64 " delivered=%" PRIu64
                " pending=%" PRIu64 " abandoned=%" PRIu64 "\n",
                accepted, delivered, accepted - delivered - abandoned, abandoned);
    }
}

bool plxd_sets_send(plxd_sets_t *s, unsigned route, plxd_set_tx_t *tx)
{
    plxd_delivery_t *d;
    bool ready = false;

    (void)pthread_mutex_lock(&s->lock);
    d = s->out[route];
    if (d && d->targets && d->deadline_ns > plx_now_ns()) {
        tx->id = d->id;
        tx->targets = d->targets;
        tx->len = (uint32_t)d->len;
        memcpy(tx->data, d->data, d->len);
        ready = true;
    }
    (void)pthread_mutex_unlock(&s->lock);
    return ready;
}

void plxd_sets_ack(plxd_sets_t *s, unsigned route, unsigned peer, uint64_t id, int status)
{
    plxd_delivery_t *d;

    (void)pthread_mutex_lock(&s->lock);
    d = s->out[route];
    if (d && d->id == id && (d->targets & PLXD_BIT(peer))) {
        d->targets &= ~PLXD_BIT(peer);
        if (status != PLX_OK) {
            d->status = status;
        }
        (void)plxd_collect(s);
    }
    (void)pthread_mutex_unlock(&s->lock);
}
