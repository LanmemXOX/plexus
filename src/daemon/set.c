/* One lock serializes changes to subscriptions, SET snapshots and completion.
 * No application callback, blocking I/O or network transmission runs under this lock. */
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
_Static_assert(PLX_MAX_SUBSCRIPTIONS * PLX_SHM_MAX_CONNECTIONS < (1u << 20u), "SET subscriber count");
_Static_assert(PLXD_IDS <= UINT8_MAX, "SET peer count");

#define PLXD_INBOX_DEPTH 16u
#define SUB_BIT(i) (UINT64_C(1) << (i))
#define CLIENT_BIT(i) SUB_BIT((i) % 64u)

/* The list is ordered by acceptance. Each subscriber consumes its own FIFO. */
typedef struct plxd_delivery_s {
    struct plxd_delivery_s *next;
    uint64_t id, targets;
    uint64_t revisions[PLXD_IDS + 1u]; /* immutable across SET retries */
    uint64_t groups; /* Dense blocks for the occupied 64-connection ranges only. */
    unsigned index, route, remaining;
    bool inbound;
    int status;
    size_t len;
    uint8_t *data;
    uint64_t pending[];
} plxd_delivery_t;

static uint64_t *plxd_mask(plxd_delivery_t *d, unsigned client)
{
    uint64_t group = UINT64_C(1) << (client / 64u);
    if (!(d->groups & group)) {
        return NULL;
    }
    unsigned offset = __builtin_popcountll(d->groups & (group - 1u)) * 64u;
    return &d->pending[offset + client % 64u];
}

static bool plxd_waiting(plxd_delivery_t *d, unsigned client, uint64_t bits)
{
    uint64_t *mask = plxd_mask(d, client);
    return mask && (*mask & bits);
}

/* Index each binding by both subscription (enumeration/removal) and
 * concrete topic (fanout). No string matching on the publish path. */
typedef struct plxd_origin_s {
    uint64_t boot, floor;
} plxd_origin_t;

typedef struct plxd_binding_s {
    struct plxd_binding_s *peer;
    uint64_t cursor, joined; /* Mirrors use their registration revision as joined. */
    uint32_t size;
    uint16_t index, client;
    uint8_t slot;
    bool mirror;
    plxd_origin_t origin[]; /* Only mirrors. */
} plxd_binding_t;

typedef struct plxd_subscription_s {
    plxd_binding_t *single, **items;
    unsigned count, capacity;
    struct plxd_subscription_s *next;
    char pattern[PLX_MAX_TOPIC + 1u];
    unsigned client, slot;
    uint64_t serial;
    int error;
} plxd_subscription_t;

_Static_assert(PLXD_META_COUNT <= UINT16_MAX + 1u, "binding index width");
_Static_assert(PLX_SHM_MAX_CONNECTIONS <= UINT16_MAX + 1u, "binding client width");

struct plxd_sets_s {
    pthread_mutex_t lock;
    plx_meta_t *meta;
    plxd_subscription_t **slots[PLX_SHM_MAX_CONNECTIONS];
    unsigned registrations;
    plxd_subscription_t *watches;
    plxd_binding_t *bindings[PLXD_META_COUNT];
    uint32_t imports[PLXD_ROUTES + 1u], exports[PLXD_ROUTES + 1u];
    uint64_t peers[PLXD_ROUTES + 1u][PLXD_IDS + 1u]; /* route, peer -> join epoch */
    bool demand;
    uint64_t interest;
    plxd_target_t *receivers[PLXD_META_COUNT + 1u];
    uint64_t targets[PLXD_META_COUNT + 1u];
    uint64_t requested[PLXD_ROUTES + 1u];
    uint64_t serial, revision, revisions[PLXD_PAGES][PLXD_IDS + 1u];
    _Atomic bool changed;
    uint32_t discovery_ms;
    plxd_delivery_t *head;
    plxd_delivery_t *out[PLXD_META_COUNT + 1u];
    _Atomic uint64_t active[PLXD_PAGES], fresh[PLXD_PAGES];
    uint64_t accepted, delivered, abandoned;
    int event;
};

plxd_sets_t *plxd_sets_open(plx_meta_t *meta)
{
    plxd_sets_t *s = calloc(1u, sizeof(*s));

    if (s != NULL) {
        s->meta = meta;
        for (unsigned i = 0u; i < PLXD_PAGES; i++) {
            atomic_init(&s->active[i], 0u);
            atomic_init(&s->fresh[i], 0u);
        }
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

    atomic_store(&meta->set_members, (epoch << 28u) | (remote << 20u) | local);
    return epoch;
}

/* Recompute just one connection bit, including later deliveries already queued. */
static void plxd_refresh_pending(plxd_sets_t *s, unsigned index, unsigned client)
{
    plxd_delivery_t *d;
    _Atomic uint64_t *word = &plx_segment(&s->meta[index], client / 64u)->pending;

    for (d = s->head; d != NULL; d = d->next) {
        if (d->index == index && plxd_waiting(d, client, UINT64_MAX)) {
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
        if (!s->demand) {
            (void)atomic_fetch_and(&s->active[PAGE(d->route)], ~SLOT(d->route));
        }
    }
    for (uint64_t bits = d->groups; bits; bits &= bits - 1u) {
        unsigned base = __builtin_ctzll(bits) * 64u;
        for (client = base; client < base + 64u; ++client) {
            if (plxd_waiting(d, client, UINT64_MAX)) {
                plxd_refresh_pending(s, d->index, client);
            }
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
                if (!s->demand) {
                    (void)atomic_fetch_and(&s->active[PAGE(d->route)], ~SLOT(d->route));
                }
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

/* '*' is the only metacharacter. Match whole names, including slashes,
 * without recursion or any pattern-derived allocation. */
bool plxd_matches(const char *pattern, const char *name)
{
    const char *star = NULL, *retry = NULL;

    while (*name) {
        if (*pattern == '*') {
            star = ++pattern;
            retry = name;
        } else if (*pattern == *name) {
            pattern++;
            name++;
        } else if (star) {
            pattern = star;
            name = ++retry;
        } else {
            return false;
        }
    }
    while (*pattern == '*') {
        pattern++;
    }
    return !*pattern;
}

static int plxd_new_subscription(plxd_sets_t *s, unsigned client, plxd_subscription_t **out)
{
    unsigned slot;
    plxd_subscription_t *sub;

    if (s->demand && s->registrations == UINT16_MAX) {
        return PLX_ERR_LIMIT; /* Interest page count is a 16-bit wire field. */
    }
    if (!s->slots[client]) {
        s->slots[client] = calloc(PLX_MAX_SUBSCRIPTIONS, sizeof(*s->slots[client]));
        if (!s->slots[client]) {
            return PLX_ERR_NOMEM;
        }
    }
    for (slot = 0u; slot < PLX_MAX_SUBSCRIPTIONS; slot++) {
        if (!s->slots[client][slot]) {
            sub = calloc(1u, sizeof(*sub));
            if (!sub) {
                return PLX_ERR_NOMEM;
            }
            sub->items = &sub->single;
            sub->capacity = 1u;
            sub->client = client;
            sub->slot = slot;
            if (s->demand) {
                sub->serial = s->interest = plxd_changed(s);
            }
            s->slots[client][slot] = sub;
            s->registrations++;
            *out = sub;
            return PLX_OK;
        }
    }
    return PLX_ERR_LIMIT;
}

/* Keep one match inline. Only the pointer array moves on growth, so
 * the per-topic peer lists and all previously issued offsets stay valid. */
static int plxd_reserve_match(plxd_subscription_t *sub)
{
    if (sub->count < sub->capacity) {
        return PLX_OK;
    }
    if (sub->count >= PLXD_META_COUNT) {
        return PLX_ERR_LIMIT;
    }
    unsigned count = sub->capacity * 2u;
    bool single = sub->items == &sub->single;
    plxd_binding_t **items = realloc(single ? NULL : sub->items, count * sizeof(*items));
    if (!items) {
        return PLX_ERR_NOMEM;
    }
    if (single) {
        items[0] = sub->single;
    }
    sub->items = items;
    sub->capacity = count;
    return PLX_OK;
}

/* On input, a nonzero revision denotes a mirror. Assign the actual
 * registration revision while holding the same lock as FILTER generation. */
static int plxd_bind(plxd_sets_t *s, plxd_subscription_t *sub, const plxd_match_t *match,
                     plxd_attach_fn attach, void *state)
{
    if (match->index >= PLXD_META_COUNT) {
        return PLX_ERR_INVAL;
    }
    int result = plxd_reserve_match(sub);
    if (result != PLX_OK) {
        return result;
    }
    plxd_binding_t *b = calloc(1u, sizeof(*b) + (match->revision ? sizeof(*b->origin) : 0u));
    plx_meta_t *meta = &s->meta[match->index];

    if (!b) {
        return PLX_ERR_NOMEM;
    }
    if (attach) {
        result = attach(state, sub->client, match->index);
        if (result != PLX_OK) {
            free(b);
            return result;
        }
    }
    b->client = sub->client;
    b->slot = sub->slot;
    b->index = (uint16_t)match->index;
    b->size = match->size;
    b->cursor = match->cursor;
    b->mirror = match->revision != 0u;
    b->joined = plxd_membership(meta, 1, 0);
    if (b->mirror) {
        b->joined = s->demand ? sub->serial : plxd_changed(s);
    }
    sub->items[sub->count++] = b;
    b->peer = s->bindings[match->index];
    s->bindings[match->index] = b;
    uint64_t bit = CLIENT_BIT(b->client);
    if (!(atomic_fetch_or(&plx_segment(meta, b->client / 64u)->subscribers, bit) & bit)) {
        atomic_fetch_add(&meta->notify_clients, 1u);
    }
    return PLX_OK;
}

/* A slot cannot be reused until every outstanding delivery has dropped it. */
static void plxd_drop_slot(plxd_sets_t *s, unsigned client, unsigned slot)
{
    plxd_subscription_t *sub = s->slots[client][slot], **link;
    plxd_binding_t *b, *other, **entry;
    plxd_delivery_t *d;
    unsigned index;

    if (sub->pattern[0]) {
        link = &s->watches;
        while (*link != sub) {
            link = &(*link)->next;
        }
        *link = sub->next;
    }
    s->slots[client][slot] = NULL;
    s->registrations--;
    if (s->demand) {
        s->interest = plxd_changed(s);
    }
    for (d = s->head; d; d = d->next) {
        if (plxd_waiting(d, client, SUB_BIT(slot))) {
            *plxd_mask(d, client) &= ~SUB_BIT(slot);
            d->remaining--;
            d->status = PLX_ERR_DELIVERY;
        }
    }
    for (unsigned i = 0u; i < sub->count; i++) {
        b = sub->items[i];
        index = b->index;
        entry = &s->bindings[index];
        while (*entry != b) {
            entry = &(*entry)->peer;
        }
        *entry = b->peer;
        (void)plxd_membership(&s->meta[index], -1, 0);
        if (b->mirror && !s->demand) {
            (void)plxd_changed(s);
        }
        plxd_refresh_pending(s, index, client);
        other = s->bindings[index];
        while (other && other->client != client) {
            other = other->peer;
        }
        if (!other) {
            plx_meta_t *meta = &s->meta[index];
            if (atomic_fetch_and(&plx_segment(meta, client / 64u)->subscribers, ~CLIENT_BIT(client)) & CLIENT_BIT(client)) {
                atomic_fetch_sub(&meta->notify_clients, 1u);
            }
        }
        free(b);
    }
    if (sub->items != &sub->single) {
        free(sub->items);
    }
    free(sub);
}

int plxd_sets_watch(plxd_sets_t *s, unsigned client, const char *pattern,
                    const plxd_match_t *matches, unsigned count, uint64_t *slot)
{
    plxd_subscription_t *sub = NULL;
    unsigned i;
    int result;

    (void)pthread_mutex_lock(&s->lock);
    result = plxd_new_subscription(s, client, &sub);
    if (result == PLX_OK) {
        memcpy(sub->pattern, pattern, strlen(pattern) + 1u);
        sub->next = s->watches;
        s->watches = sub;
        *slot = sub->slot;
        for (i = 0u; i < count; i++) {
            result = plxd_bind(s, sub, &matches[i], NULL, NULL);
            if (result != PLX_OK) {
                plxd_drop_slot(s, client, sub->slot);
                break;
            }
        }
    }
    (void)pthread_mutex_unlock(&s->lock);
    return result;
}

/* Called before the creating process gets its first writable mapping.
 * attach only updates reference counts and checks connection quotas. */
void plxd_sets_expand(plxd_sets_t *s, const plxd_match_t *match,
                      plxd_attach_fn attach, void *state)
{
    plxd_subscription_t *sub;
    plx_meta_t *bell;
    int result;

    (void)pthread_mutex_lock(&s->lock);
    for (sub = s->watches; sub; sub = sub->next) {
        if (!plxd_matches(sub->pattern, plx_name(s->meta, match->index))) {
            continue;
        }
        result = plxd_bind(s, sub, match, attach, state);
        if (result != PLX_OK) {
            sub->error = result;
        }
        bell = &s->meta[PLXD_WATCH_INDEX(sub->client)];
        (void)atomic_fetch_add(&bell->watch_revision, 1u);
        (void)atomic_fetch_add(&bell->doorbell, 1u);
        if (plx_shm_has_waiters(bell)) {
            (void)syscall(SYS_futex, &bell->doorbell, FUTEX_WAKE, INT_MAX, NULL, NULL, 0);
        }
    }
    (void)pthread_mutex_unlock(&s->lock);
}

void plxd_sets_leave(plxd_sets_t *s, unsigned client)
{
    unsigned slot;

    (void)pthread_mutex_lock(&s->lock);
    for (slot = 0u; s->slots[client] && slot < PLX_MAX_SUBSCRIPTIONS; slot++) {
        if (s->slots[client][slot]) {
            plxd_drop_slot(s, client, slot);
        }
    }
    free(s->slots[client]);
    s->slots[client] = NULL;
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
    plxd_binding_t *b;
    unsigned client, peer, depth = 0u;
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
        targets = s->targets[route];
        /* A peer may join between the writer's reservation and this request. */
        if (epoch != PLXD_SET_EPOCH(atomic_load(&meta->set_members))) {
            uint64_t todo = targets;
            while (todo) {
                peer = 1u + (unsigned)__builtin_ctzll(todo);
                todo &= todo - 1u;
                uint64_t joined = 0u;
                if (s->demand) {
                    for (plxd_target_t *t = s->receivers[route]; t; t = t->next) {
                        if (t->peer == peer) {
                            joined = t->epoch;
                            break;
                        }
                    }
                } else {
                    joined = s->peers[route][peer];
                }
                if (joined > epoch) {
                    targets &= ~PLXD_BIT(peer);
                }
            }
        }
        remote = (unsigned)__builtin_popcountll(targets);
        if (targets && len > PLX_SET_REMOTE_MAX) {
            result = PLX_ERR_LIMIT;
            goto out;
        }
    }
    uint64_t groups = 0u;
    for (b = s->bindings[index]; b; b = b->peer) {
        if (b->joined <= epoch) {
            groups |= UINT64_C(1) << (b->client / 64u);
        }
    }
    size_t words = (size_t)__builtin_popcountll(groups) * 64u;
    d = calloc(1u, sizeof(*d) + words * sizeof(uint64_t) + len);
    if (!d) {
        result = PLX_ERR_NOMEM;
        goto out;
    }
    d->groups = groups;
    d->data = (uint8_t *)(d->pending + words);
    for (b = s->bindings[index]; b; b = b->peer) {
        if (b->joined <= epoch) {
            *plxd_mask(d, b->client) |= SUB_BIT(b->slot);
            d->remaining++;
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
        s->out[route] = d;
        if (s->demand) {
            for (plxd_target_t *t = s->receivers[route]; t; t = t->next) {
                d->revisions[t->peer] = t->revision;
            }
        } else {
            memcpy(d->revisions, s->revisions[PAGE(route)], sizeof(d->revisions));
            (void)atomic_fetch_or(&s->active[PAGE(route)], SLOT(route));
            (void)atomic_fetch_or(&s->fresh[PAGE(route)], SLOT(route));
        }
        (void)eventfd_write(s->event, 1u);
    }
    if (d->remaining) {
        for (uint64_t bits = d->groups; bits; bits &= bits - 1u) {
            unsigned w = __builtin_ctzll(bits);
            uint64_t pending = 0u;
            for (client = 64u * w; client < 64u * (w + 1u); ++client) {
                if (plxd_waiting(d, client, UINT64_MAX)) {
                    pending |= CLIENT_BIT(client);
                }
            }
            atomic_fetch_or(&plx_segment(meta, w)->pending, pending);
        }
        plx_mark_dirty(s->meta, index);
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
    plxd_subscription_t *sub = NULL;
    plxd_binding_t *b;
    int result = PLX_ERR_NOTFOUND;

    if (r->op == PLXD_SUB_ADD) {
        plxd_match_t match = {.index = r->index, .revision = route < 0};

        result = plxd_new_subscription(s, client, &sub);
        if (result == PLX_OK) {
            result = plxd_bind(s, sub, &match, NULL, NULL);
            if (result != PLX_OK) {
                plxd_drop_slot(s, client, sub->slot);
            } else {
                reply->id = sub->slot;
                reply->revision = sub->single->mirror ? sub->single->joined : 0u;
            }
        }
        return result;
    }
    if (slot >= PLX_MAX_SUBSCRIPTIONS || !s->slots[client] || !(sub = s->slots[client][slot])) {
        return PLX_ERR_INVAL;
    }
    if (r->op == PLXD_SUB_ORIGIN) {
        for (b = s->bindings[r->index]; b; b = b->peer) {
            if (b->client == client && b->slot == slot && b->mirror && b->origin->boot) {
                reply->id = b->origin->boot;
                reply->revision = b->origin->floor;
                return PLX_OK;
            }
        }
        return PLX_ERR_NOTFOUND;
    }
    if (r->op == PLXD_SUB_LIST) {
        if (!sub->pattern[0] || r->index != PLXD_WATCH_INDEX(client)) {
            return PLX_ERR_INVAL;
        }
        /* Report a quota/allocation failure once. All successful bindings
         * stay consumable, including SETs already waiting for this client. */
        if (sub->error) {
            result = sub->error;
            sub->error = PLX_OK;
            return result;
        }
        /* The client cursor is an absolute offset in this append-only list. */
        for (uint64_t i = r->id; i < sub->count && reply->len + sizeof(plxd_match_t) <= sizeof(reply->data); i++) {
            b = sub->items[i];
            plxd_match_t match = {.index = b->index, .size = b->size, .cursor = b->cursor,
                                  .revision = b->mirror ? b->joined : 0u};
            memcpy(reply->data + reply->len, &match, sizeof(match));
            reply->len += sizeof(match);
        }
        reply->revision = atomic_load(&s->meta[r->index].watch_revision);
        return PLX_OK;
    }
    if (r->op == PLXD_SUB_REMOVE) {
        if (r->index != (sub->pattern[0] ? PLXD_WATCH_INDEX(client) : sub->single->index)) {
            return PLX_ERR_INVAL;
        }
        plxd_drop_slot(s, client, slot);
        result = PLX_OK;
    } else if (r->op == PLXD_SET_READ || r->op == PLXD_SET_ACK) {
        for (d = s->head; d; d = d->next) {
            if (d->index != r->index || !(plxd_waiting(d, client, SUB_BIT(slot)))) {
                continue;
            }
            if (r->op == PLXD_SET_READ) {
                reply->id = d->id;
                reply->len = (uint32_t)d->len;
                memcpy(reply->data, d->data, d->len);
                result = PLX_OK;
            } else if (r->id == d->id) {
                *plxd_mask(d, client) &= ~SUB_BIT(slot);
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
                       plxd_set_reply_t *reply, int route, const plx_set_slot_t *slot)
{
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
        reply->status = plxd_subscription(s, client, r, reply, route);
        plxd_collect(s);
    }
    (void)pthread_mutex_unlock(&s->lock);
    return keep;
}

bool plxd_sets_unbind(plxd_sets_t *s, unsigned route, unsigned index)
{
    bool ok = false;

    (void)pthread_mutex_lock(&s->lock);
    if ((s->imports[route] == index + 1u || s->exports[route] == index + 1u) &&
        !s->bindings[index] && !s->out[route] && !s->targets[route] &&
        atomic_load(&s->meta[index].set_state) <= 0) {
        for (plxd_delivery_t *d = s->head; d; d = d->next) {
            if (d->index == index) {
                goto out;
            }
        }
        s->imports[route] = s->exports[route] = 0u;
        s->requested[route] = 0u;
        ok = true;
    }
out:
    (void)pthread_mutex_unlock(&s->lock);
    return ok;
}

void plxd_sets_bind(plxd_sets_t *s, int route, uint32_t index)
{
    (void)pthread_mutex_lock(&s->lock);
    if (s->demand) {
        (void)pthread_mutex_unlock(&s->lock);
        return;
    }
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
    if ((s->demand || s->imports[route]) && revision && revision <= s->revision) {
        index = (s->demand ? route : s->imports[route]) - 1u;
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

/* A recycled wire ID can only carry SETs addressed to a new filter. */
uint64_t plxd_sets_barrier(plxd_sets_t *s)
{
    uint64_t revision;
    (void)pthread_mutex_lock(&s->lock);
    revision = ++s->revision;
    (void)pthread_mutex_unlock(&s->lock);
    return revision;
}

bool plxd_sets_changed(plxd_sets_t *s)
{
    return atomic_load(&s->changed) && atomic_exchange(&s->changed, false);
}

/* Read the complete filter and its revision as one snapshot. */
plxd_map_t plxd_sets_interest(plxd_sets_t *s, uint64_t *revision, uint64_t *joins)
{
    unsigned route;
    plxd_map_t mask = {0};

    (void)pthread_mutex_lock(&s->lock);
    *revision = s->revision;
    for (route = 1u; route <= PLXD_ROUTES; route++) {
        plxd_binding_t *head, *pending;
        unsigned index;
        if (!s->imports[route]) {
            continue;
        }
        index = s->imports[route] - 1u;
        head = s->bindings[index];
        if (!head) {
            s->requested[route] = 0u;
            continue;
        }
        /* Retain the first outstanding registration until its ACK arrives.
         * Later subscribers get a separate cutoff, even on the same route. */
        pending = NULL;
        if (s->requested[route] > atomic_load(&plx_receipt(&s->meta[index])->revision)) {
            for (pending = head; pending && pending->joined > s->requested[route]; pending = pending->peer) {
            }
            if (pending && pending->mirror && pending->origin->boot) {
                pending = NULL;
            }
        }
        if (!pending) {
            s->requested[route] = head->joined;
        }
        joins[route] = s->requested[route];
        plxd_add(&mask, route);
    }
    (void)pthread_mutex_unlock(&s->lock);
    return mask;
}

/* Network worker is the sole writer. Waiters are clients, never the main
 * daemon loop, so two peers can subscribe to each other simultaneously. */
static void plxd_confirm(plx_meta_t *meta, uint64_t revision, uint64_t boot, uint64_t floor)
{
    plx_receipt_t *receipt = plx_receipt(meta);
    if (revision > atomic_load(&receipt->revision)) {
        (void)atomic_fetch_add(&receipt->ack, 1u);
        atomic_store(&receipt->boot, boot);
        atomic_store(&receipt->floor, floor);
        atomic_store(&receipt->revision, revision);
        (void)atomic_fetch_add(&receipt->ack, 1u);
        (void)syscall(SYS_futex, &receipt->ack, FUTEX_WAKE, INT_MAX, NULL, NULL, 0);
        /* A caller may already be polling after offline registration. */
        if (boot) {
            (void)atomic_fetch_add(&meta->doorbell, 1u);
            if (plx_shm_has_waiters(meta)) {
                (void)syscall(SYS_futex, &meta->doorbell, FUTEX_WAKE, INT_MAX, NULL, NULL, 0);
            }
        }
    }
}

void plxd_source_ready(plx_meta_t *meta)
{
    plxd_confirm(meta, 1u, 0u, 0u);
}

/* Only the acknowledged sources in this snapshot may finish discovery. */
void plxd_sets_discovered(plxd_sets_t *s, plxd_map_t mask)
{
    unsigned route;

    (void)pthread_mutex_lock(&s->lock);
    for (route = 1u; route <= PLXD_ROUTES; route++) {
        if (plxd_has(&mask, route) && s->exports[route]) {
            plxd_source_ready(&s->meta[s->exports[route] - 1u]);
        }
    }
    (void)pthread_mutex_unlock(&s->lock);
}

void plxd_sets_confirm(plxd_sets_t *s, unsigned route, uint64_t revision,
                       uint64_t boot, uint64_t floor)
{
    unsigned index;
    plx_meta_t *meta;
    plxd_binding_t *b;

    (void)pthread_mutex_lock(&s->lock);
    if (!route || route > PLXD_META_COUNT || (!s->demand && (route > PLXD_ROUTES || !s->imports[route]))) {
        (void)pthread_mutex_unlock(&s->lock);
        return;
    }
    index = (s->demand ? route : s->imports[route]) - 1u;
    meta = &s->meta[index];
    if (revision <= atomic_load(&plx_receipt(meta)->revision)) {
        (void)pthread_mutex_unlock(&s->lock);
        return;
    }
    /* A later registration can replace the shared watermark before an
     * earlier reader ever polls. Preserve the first confirmed cutoff for
     * that binding, including when its mapping has not yet been fetched. */
    for (b = s->bindings[index]; b; b = b->peer) {
        if (b->mirror && b->joined <= revision && !b->origin->boot) {
            b->origin->boot = boot;
            b->origin->floor = floor;
        }
    }
    if (s->bindings[index] && s->bindings[index]->joined > revision) {
        atomic_store(&s->changed, true);
    }
    (void)pthread_mutex_unlock(&s->lock);
    plxd_confirm(meta, revision, boot, floor);
    plx_mark_dirty(s->meta, index);
}

/* A zero revision revokes an entire peer. A normal filter change must not
 * retarget a SET whose writer has reserved the slot but not yet handed its
 * bytes to the daemon. In that short window retry on the next full filter. */
bool plxd_sets_filter(plxd_sets_t *s, unsigned peer, unsigned page, uint64_t filter, uint64_t revision)
{
    plxd_delivery_t *d;
    unsigned route;
    bool present, applied = false;
    uint64_t epoch;
    int32_t state;

    (void)pthread_mutex_lock(&s->lock);
    if (revision && revision != s->revisions[page][peer]) {
        EACH_PAGE_ROUTE(route, page) {
            if (s->peers[route][peer]) {
                state = atomic_load(&s->meta[s->exports[route] - 1u].set_state);
                if (state > 0 && state != PLXD_SET_INFLIGHT) {
                    goto out;
                }
            }
        }
    }
    s->revisions[page][peer] = revision;
    EACH_PAGE_ROUTE(route, page) {
        present = (filter & SLOT(route)) != 0u;
        if (s->exports[route] && present != (s->peers[route][peer] != 0u)) {
            epoch = plxd_membership(&s->meta[s->exports[route] - 1u], 0, present ? 1 : -1);
            s->peers[route][peer] = present ? epoch : 0u;
            s->targets[route] ^= PLXD_BIT(peer);
        }
    }
    for (d = s->head; d; d = d->next) {
        if ((d->targets & PLXD_BIT(peer)) && PAGE(d->route) == page && !(filter & SLOT(d->route))) {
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

plxd_map_t plxd_sets_active(const plxd_sets_t *s)
{
    plxd_map_t result;
    for (unsigned i = 0u; i < PLXD_PAGES; i++) {
        result.page[i] = atomic_load(&s->active[i]);
    }
    return result;
}

/* UDP also needs an eventfd to interrupt ppoll. The busy-polling PMD
 * observes new operations without a syscall in its idle loop. */
plxd_map_t plxd_sets_fresh(plxd_sets_t *s)
{
    plxd_map_t result;
    for (unsigned i = 0u; i < PLXD_PAGES; i++) {
        result.page[i] = atomic_load(&s->fresh[i]) ? atomic_exchange(&s->fresh[i], 0u) : 0u;
    }
    return result;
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

bool plxd_sets_ack(plxd_sets_t *s, unsigned route, unsigned peer, uint64_t id,
                   uint64_t revision, int status)
{
    plxd_delivery_t *d;

    bool matches;

    (void)pthread_mutex_lock(&s->lock);
    d = s->out[route];
    matches = d && d->id == id && d->revisions[peer] == revision &&
              (d->targets & PLXD_BIT(peer));
    if (matches && status != PLX_ERR_BUSY) {
        d->targets &= ~PLXD_BIT(peer);
        if (status != PLX_OK) {
            d->status = status == PLX_ERR_NOTFOUND ? PLX_ERR_DELIVERY : status;
        }
        plxd_collect(s);
    }
    (void)pthread_mutex_unlock(&s->lock);
    return matches;
}

void plxd_sets_demand(plxd_sets_t *s)
{
    s->demand = true;
    s->interest = 1u;
}

/* A different subscriber generation must not take over a command reserved
 * before it joined. Existing delivery records retain their own revisions. */
void plxd_sets_target(plxd_sets_t *s, unsigned route, plxd_target_t *t, uint64_t revision)
{
    uint64_t bit = PLXD_BIT(t->peer);
    (void)pthread_mutex_lock(&s->lock);
    if (!t->revision && revision) {
        t->epoch = plxd_membership(&s->meta[route - 1u], 0, 1);
        t->next = s->receivers[route];
        s->receivers[route] = t;
        s->targets[route] |= bit;
    } else if (t->revision && !revision) {
        plxd_target_t **link = &s->receivers[route];
        while (*link && *link != t) {
            link = &(*link)->next;
        }
        if (*link) {
            *link = t->next;
            (void)plxd_membership(&s->meta[route - 1u], 0, -1);
            s->targets[route] &= ~bit;
            plxd_delivery_t *d = s->out[route];
            if (d && (d->targets & bit)) {
                d->targets &= ~bit;
                d->status = PLX_ERR_DELIVERY;
                plxd_collect(s);
            }
        }
    }
    t->revision = revision;
    (void)pthread_mutex_unlock(&s->lock);
}

/* Bound work per visit and rotate if more commands are pending. */
unsigned plxd_sets_pending(plxd_sets_t *s, unsigned *routes, unsigned capacity, unsigned *cursor)
{
    unsigned count = 0u, skip = *cursor;
    (void)pthread_mutex_lock(&s->lock);
    plxd_delivery_t *d = s->head;
    while (d && count < capacity) {
        if (d->targets) {
            if (skip) {
                skip--;
            } else {
                routes[count++] = d->route;
            }
        }
        d = d->next;
    }
    *cursor = d ? *cursor + count : 0u;
    (void)pthread_mutex_unlock(&s->lock);
    return count;
}

static const char *plxd_pattern(const plxd_sets_t *s, const plxd_subscription_t *sub)
{
    return sub->pattern[0] ? sub->pattern : plx_name(s->meta, sub->single->index);
}

static int compare_patterns(const void *a, const void *b)
{
    const plxd_pattern_t *x = a, *y = b;
    return strcmp(x->name, y->name);
}

/* Keep the newest live join per expression. The receiver still needs its
 * serial to exclude late subscribers from pre-join commands and samples. */
int plxd_sets_patterns(plxd_sets_t *s, plxd_pattern_t **patterns, unsigned *count, uint64_t *revision)
{
    unsigned total = 0u;
    int result = PLX_OK;
    (void)pthread_mutex_lock(&s->lock);
    if (*revision != s->interest) {
        for (unsigned c = 0; c < PLX_SHM_MAX_CONNECTIONS; c++) {
            for (unsigned i = 0; s->slots[c] && i < PLX_MAX_SUBSCRIPTIONS; i++) {
                total += s->slots[c][i] != NULL;
            }
        }
        plxd_pattern_t *list = calloc(total ? total : 1u, sizeof(*list));
        if (!list) {
            result = PLX_ERR_NOMEM;
        } else {
            free(*patterns);
            *patterns = list;
            *count = total;
            *revision = s->interest;
            for (unsigned c = 0; c < PLX_SHM_MAX_CONNECTIONS; c++) {
                for (unsigned i = 0; s->slots[c] && i < PLX_MAX_SUBSCRIPTIONS; i++) {
                    plxd_subscription_t *sub = s->slots[c][i];
                    if (sub) {
                        list->serial = sub->serial;
                        strcpy(list->name, plxd_pattern(s, sub));
                        list++;
                    }
                }
            }
        }
    }
    (void)pthread_mutex_unlock(&s->lock);
    if (total > 1u && result == PLX_OK) {
        plxd_pattern_t *v = *patterns;
        unsigned used = 1u;
        qsort(v, total, sizeof(*v), compare_patterns);
        for (unsigned i = 1u; i < total; ++i) {
            if (strcmp(v[used - 1u].name, v[i].name)) {
                v[used++] = v[i];
            } else if (v[used - 1u].serial < v[i].serial) {
                v[used - 1u].serial = v[i].serial;
            }
        }
        if (used < total) {
            plxd_pattern_t *smaller = realloc(v, used * sizeof(*v));
            if (smaller) {
                *patterns = smaller;
            }
            *count = used;
        }
    }
    return result;
}

bool plxd_sets_wanted(plxd_sets_t *s, const char *name, uint64_t serial)
{
    bool found = false;
    (void)pthread_mutex_lock(&s->lock);
    for (unsigned c = 0; !found && c < PLX_SHM_MAX_CONNECTIONS; c++) {
        for (unsigned i = 0; s->slots[c] && i < PLX_MAX_SUBSCRIPTIONS; i++) {
            plxd_subscription_t *sub = s->slots[c][i];
            if (sub && sub->serial == serial && plxd_matches(plxd_pattern(s, sub), name)) {
                found = true;
                break;
            }
        }
    }
    (void)pthread_mutex_unlock(&s->lock);
    return found;
}
