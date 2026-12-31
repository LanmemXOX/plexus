/* One lock serializes changes to subscriptions, SET snapshots and completion.
 * No callback, blocking I/O or network transmission runs under this lock. */
#define _GNU_SOURCE
#include "lib/internal.h"
#include "set.h"

#include <inttypes.h>
#include <limits.h>
#include <linux/futex.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <unistd.h>

_Static_assert(PLX_MAX_SUBSCRIPTIONS <= 64u, "one subscription bitmap per connection");
_Static_assert(PLX_MAX_SUBSCRIPTIONS * PLX_SHM_MAX_CONNECTIONS <= UINT16_MAX, "SET subscriber count");
_Static_assert(PLXD_IDS <= UINT8_MAX, "SET peer count");

#define PLXD_INBOX_DEPTH 16u
#define SUB_BIT(i) (UINT64_C(1) << (i))
#define CLIENT_BIT(i) SUB_BIT((i) % 64u)

/* The list is ordered by acceptance. Each subscriber consumes its own FIFO. */
typedef struct plxd_delivery_s {
    struct plxd_delivery_s *next;
    uint64_t id, targets;
    uint64_t revisions[PLXD_IDS + 1u]; /* immutable across SET retries */
    uint64_t pending[PLX_SHM_MAX_CONNECTIONS];
    unsigned index, route, remaining;
    bool inbound;
    int status;
    size_t len;
    uint8_t data[];
} plxd_delivery_t;

struct plxd_sets_s {
    pthread_mutex_t lock;
    plx_meta_t *meta;
    uint32_t slots[PLX_SHM_MAX_CONNECTIONS][PLX_MAX_SUBSCRIPTIONS]; /* index + 1 */
    uint64_t joined[PLX_SHM_MAX_CONNECTIONS][PLX_MAX_SUBSCRIPTIONS];
    uint32_t imports[PLXD_IDS + 1u], exports[PLXD_IDS + 1u];
    uint64_t peers[PLXD_IDS + 1u][PLXD_IDS + 1u]; /* route, peer -> join epoch */
    uint64_t serial, revision, revisions[PLXD_IDS + 1u];
    _Atomic bool changed;
    uint32_t discovery_ms;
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
        atomic_init(&s->changed, false);
        s->revision = 1u;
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

/* The daemon is the only membership writer. A publisher captures this
 * single word before sending. Later registrations cannot inherit old SETs. */
static uint64_t plxd_membership(plx_meta_t *meta, int local_delta, int remote_delta)
{
    uint64_t old = atomic_load(&meta->set_members);
    uint64_t epoch = PLXD_SET_EPOCH(old) + 1u;
    unsigned local = (unsigned)((int)PLXD_SET_LOCAL(old) + local_delta);
    unsigned remote = (unsigned)((int)PLXD_SET_REMOTE(old) + remote_delta);

    atomic_store(&meta->set_members, (epoch << 24u) | (remote << 16u) | local);
    return epoch;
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
    if (d->inbound) {
        if (status == PLX_OK) {
            s->delivered++;
        } else {
            s->abandoned++;
        }
    } else {
        plx_set_complete(&s->meta[d->index], status);
    }
    free(d);
}

/* Only completion, withdrawal or loss of a target releases the slot.
 * A waiting writer timing out never removes another writer's message. */
static void plxd_collect(plxd_sets_t *s)
{
    plxd_delivery_t **link = &s->head;
    plxd_delivery_t *d;

    while ((d = *link) != NULL) {
        if (!d->remaining && !d->targets) {
            plxd_finish(s, link, d->status);
        } else {
            if (d->route && !d->targets && s->out[d->route] == d) {
                s->out[d->route] = NULL;
                (void)atomic_fetch_and(&s->active, ~PLXD_BIT(d->route));
            }
            link = &d->next;
        }
    }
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

/* The revision belongs to this daemon boot. Each imported slot gets a
 * distinct join revision even if the topic bit never went down. */
static uint64_t plxd_changed(plxd_sets_t *s)
{
    s->revision++;
    atomic_store(&s->changed, true);
    (void)eventfd_write(s->event, 1u);
    return s->revision;
}

/* A slot cannot be reused until every outstanding delivery has dropped it. */
static void plxd_drop_slot(plxd_sets_t *s, unsigned client, unsigned slot)
{
    unsigned index = s->slots[client][slot] - 1u;
    unsigned i;
    plxd_delivery_t *d;

    (void)plxd_membership(&s->meta[index], -1, 0);
    s->slots[client][slot] = 0u;
    if (s->meta[index].discovery_ms) {
        PLXD_EACH(i) {
            if (s->imports[i] == index + 1u) {
                (void)plxd_changed(s);
                break;
            }
        }
    }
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
    unsigned slot;

    (void)pthread_mutex_lock(&s->lock);
    for (slot = 0u; slot < PLX_MAX_SUBSCRIPTIONS; slot++) {
        if (s->slots[client][slot]) {
            plxd_drop_slot(s, client, slot);
        }
    }
    /* Submitted messages survive the publisher closing its context. */
    plxd_collect(s);
    (void)pthread_mutex_unlock(&s->lock);
}

static int plxd_enqueue(plxd_sets_t *s, unsigned index, unsigned route, bool inbound,
                        uint64_t members, const uint8_t *data, size_t len)
{
    plxd_delivery_t **tail = &s->head;
    plxd_delivery_t *d = NULL;
    plx_meta_t *meta = &s->meta[index];
    unsigned client, slot, peer, depth = 0u;
    uint64_t targets = 0u, epoch = inbound ? members : PLXD_SET_EPOCH(members);
    unsigned remote = 0u;
    int result = PLX_ERR_BUSY;

    while (*tail) {
        if ((*tail)->index == index) {
            depth++;
            if (!inbound || depth >= PLXD_INBOX_DEPTH) {
                goto out;
            }
        }
        tail = &(*tail)->next;
    }
    if (route) {
        PLXD_EACH(peer) {
            if (s->peers[route][peer] && s->peers[route][peer] <= epoch) {
                remote++;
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
        for (slot = 0u; slot < PLX_MAX_SUBSCRIPTIONS; slot++) {
            if (s->slots[client][slot] == index + 1u && s->joined[client][slot] <= epoch) {
                d->pending[client] |= SUB_BIT(slot);
                d->remaining++;
            }
        }
    }
    if (!inbound && (d->remaining != PLXD_SET_LOCAL(members) || remote != PLXD_SET_REMOTE(members))) {
        d->status = PLX_ERR_DELIVERY;
    }
    if (!d->remaining && !targets) {
        result = inbound ? PLX_ERR_NOTFOUND : PLX_ERR_DELIVERY;
        goto out;
    }
    d->id = ++s->serial;
    d->inbound = inbound;
    d->index = index;
    d->route = route;
    d->targets = targets;
    d->len = len;
    memcpy(d->data, data, len);
    *tail = d;
    if (targets) {
        memcpy(d->revisions, s->revisions, sizeof(d->revisions));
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
                             plxd_set_reply_t *reply, int route)
{
    plxd_delivery_t *d;
    unsigned slot = r->slot;
    int result = PLX_ERR_NOTFOUND;

    if (r->op == PLXD_SUB_ADD) {
        result = PLX_ERR_LIMIT;
        for (slot = 0u; slot < PLX_MAX_SUBSCRIPTIONS; slot++) {
            if (!s->slots[client][slot]) {
                s->slots[client][slot] = r->index + 1u;
                s->joined[client][slot] = plxd_membership(&s->meta[r->index], 1, 0);
                (void)atomic_fetch_or(&s->meta[r->index].subscribers[client / 64u], CLIENT_BIT(client));
                if (route < 0) {
                    reply->revision = plxd_changed(s);
                    s->joined[client][slot] = reply->revision;
                }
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
                       int fd, int route, const plx_set_slot_t *slot)
{
    plxd_set_reply_t reply = {0};
    plx_meta_t *meta = &s->meta[r->index];
    int result = PLX_ERR_INVAL;
    bool keep = true;

    (void)pthread_mutex_lock(&s->lock);
    if (r->op == PLXD_SET_BEGIN) {
        if (atomic_load(&meta->set_state) != (int32_t)client + 1) {
            keep = false;
        } else {
            atomic_store(&meta->set_state, PLXD_SET_INFLIGHT);
            if (route >= 0 && atomic_load(&slot->len) == r->len) {
                result = plxd_enqueue(s, r->index, (unsigned)route, false, r->members, slot->data, r->len);
            }
            if (result != PLX_OK) {
                plx_set_complete(meta, result);
            }
        }
    } else {
        reply.status = plxd_subscription(s, client, r, &reply, route);
        plxd_collect(s);
    }
    (void)pthread_mutex_unlock(&s->lock);
    if (r->op != PLXD_SET_BEGIN) {
        keep = send(fd, &reply, PLXD_SET_REPLY_SIZE + reply.len, MSG_NOSIGNAL | MSG_DONTWAIT) ==
               (ssize_t)(PLXD_SET_REPLY_SIZE + reply.len);
    }
    return keep;
}

void plxd_sets_bind(plxd_sets_t *s, int route, uint32_t index)
{
    (void)pthread_mutex_lock(&s->lock);
    s->meta[index].discovery_ms = s->discovery_ms;
    if (route > 0) {
        s->exports[route] = index + 1u;
    } else if (route < 0) {
        s->imports[-route] = index + 1u;
    }
    (void)pthread_mutex_unlock(&s->lock);
}

int plxd_sets_take(plxd_sets_t *s, unsigned route, uint64_t revision,
                   const uint8_t *data, size_t len)
{
    int result = PLX_ERR_NOTFOUND;
    unsigned index;

    (void)pthread_mutex_lock(&s->lock);
    if (s->imports[route] && revision && revision <= s->revision) {
        index = s->imports[route] - 1u;
        result = plxd_enqueue(s, index, 0u, true, revision, data, len);
        if (result == PLX_OK) {
            s->accepted++;
        }
    }
    (void)pthread_mutex_unlock(&s->lock);
    return result;
}

/* Configured before either worker starts processing requests. */
void plxd_sets_configure(plxd_sets_t *s, uint32_t discovery_ms)
{
    s->discovery_ms = discovery_ms;
}

bool plxd_sets_changed(plxd_sets_t *s)
{
    return atomic_load(&s->changed) && atomic_exchange(&s->changed, false);
}

/* Read the complete filter and its revision as one snapshot. */
uint64_t plxd_sets_interest(plxd_sets_t *s, uint64_t *revision)
{
    unsigned route;
    uint64_t mask = 0u;

    (void)pthread_mutex_lock(&s->lock);
    *revision = s->revision;
    PLXD_EACH(route) {
        if (s->imports[route] &&
            PLXD_SET_LOCAL(atomic_load(&s->meta[s->imports[route] - 1u].set_members))) {
            mask |= PLXD_BIT(route);
        }
    }
    (void)pthread_mutex_unlock(&s->lock);
    return mask;
}

/* Network worker is the sole writer. Waiters are clients, never the main
 * daemon loop, so two peers can subscribe to each other simultaneously. */
static void plxd_confirm(plx_meta_t *meta, uint64_t revision, uint64_t boot, uint64_t floor)
{
    if (revision > atomic_load(&meta->filter_revision)) {
        (void)atomic_fetch_add(&meta->filter_ack, 1u);
        atomic_store(&meta->filter_boot, boot);
        atomic_store(&meta->filter_floor, floor);
        atomic_store(&meta->filter_revision, revision);
        (void)atomic_fetch_add(&meta->filter_ack, 1u);
        (void)syscall(SYS_futex, &meta->filter_ack, FUTEX_WAKE, INT_MAX, NULL, NULL, 0);
        /* A caller may already be polling after offline registration. */
        if (boot) {
            (void)atomic_fetch_add(&meta->doorbell, 1u);
            if (plx_shm_has_waiters(meta)) {
                (void)syscall(SYS_futex, &meta->doorbell, FUTEX_WAKE, INT_MAX, NULL, NULL, 0);
            }
        }
    }
}

/* All static routes are bound and held by the network worker at this point. */
void plxd_sets_discovered(plxd_sets_t *s)
{
    unsigned route;

    PLXD_EACH(route) {
        if (s->exports[route]) {
            plxd_confirm(&s->meta[s->exports[route] - 1u], 1u, 0u, 0u);
        }
    }
}

void plxd_sets_confirm(plxd_sets_t *s, unsigned route, uint64_t revision,
                       uint64_t boot, uint64_t floor)
{
    plxd_confirm(&s->meta[s->imports[route] - 1u], revision, boot, floor);
}

/* A zero revision revokes an entire peer. A normal filter change must not
 * retarget a SET whose writer has reserved the slot but not yet handed its
 * bytes to the daemon. In that short window retry on the next full filter. */
bool plxd_sets_filter(plxd_sets_t *s, unsigned peer, uint64_t filter, uint64_t revision)
{
    plxd_delivery_t *d;
    unsigned route;
    bool present, applied = false;
    uint64_t epoch;
    int32_t state;

    (void)pthread_mutex_lock(&s->lock);
    if (revision && revision != s->revisions[peer]) {
        PLXD_EACH(route) {
            if (s->peers[route][peer]) {
                state = atomic_load(&s->meta[s->exports[route] - 1u].set_state);
                if (state > 0 && state != PLXD_SET_INFLIGHT) {
                    goto out;
                }
            }
        }
    }
    s->revisions[peer] = revision;
    PLXD_EACH(route) {
        present = (filter & PLXD_BIT(route)) != 0u;
        if (s->exports[route] && present != (s->peers[route][peer] != 0u)) {
            epoch = plxd_membership(&s->meta[s->exports[route] - 1u], 0, present ? 1 : -1);
            s->peers[route][peer] = present ? epoch : 0u;
        }
    }
    for (d = s->head; d; d = d->next) {
        if ((d->targets & PLXD_BIT(peer)) && !(filter & PLXD_BIT(d->route))) {
            d->targets &= ~PLXD_BIT(peer);
            d->status = PLX_ERR_DELIVERY;
        }
    }
    plxd_collect(s);
    applied = true;
out:
    (void)pthread_mutex_unlock(&s->lock);
    return applied;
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
    if (d && d->targets) {
        tx->id = d->id;
        tx->targets = d->targets;
        memcpy(tx->revisions, d->revisions, sizeof(tx->revisions));
        tx->len = (uint32_t)d->len;
        memcpy(tx->data, d->data, d->len);
        ready = true;
    }
    (void)pthread_mutex_unlock(&s->lock);
    return ready;
}

void plxd_sets_ack(plxd_sets_t *s, unsigned route, unsigned peer, uint64_t id,
                   uint64_t revision, int status)
{
    plxd_delivery_t *d;

    (void)pthread_mutex_lock(&s->lock);
    d = s->out[route];
    if (d && d->id == id && d->revisions[peer] == revision &&
        (d->targets & PLXD_BIT(peer)) && status != PLX_ERR_BUSY) {
        d->targets &= ~PLXD_BIT(peer);
        if (status != PLX_OK) {
            d->status = status;
        }
        plxd_collect(s);
    }
    (void)pthread_mutex_unlock(&s->lock);
}
