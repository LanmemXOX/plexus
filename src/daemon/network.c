/* 2026-12-30 | v0.7 | static mesh, leased admission, exact filters and
 * optional latest-value replication. One thread owns all mutable peer state. */
#define _GNU_SOURCE
#include "flow.h"
#include "lib/internal.h"
#include "link.h"
#include "network.h"
#include "wire.h"

#include <errno.h>
#include <inttypes.h>
#include <poll.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/eventfd.h>
#include <sys/random.h>
#include <time.h>
#include <unistd.h>

#define FILTER_BYTES 24u
#define FILTER_PREFIX (FILTER_BYTES + 8u)
#define FILTER_MAX (FILTER_PREFIX + 64u * 8u + 8u)
#define PAGE_SHIFT 62u
#define REV_MASK ((UINT64_C(1) << PAGE_SHIFT) - 1u)
#define EACH_PAGE(n, page) for ((page) = 0u; (page) < (n)->cfg.pages; (page)++)
#define RECEIPT_ITEM 16u
_Static_assert(HEADER + FILTER_MAX <= PLXD_MTU, "route revisions fit");
_Static_assert(HEADER + FILTER_BYTES + 64u * RECEIPT_ITEM + 8u <= PLXD_MTU, "filter receipt fits");
#define ITEM 20u
#define MAX_SAMPLE (PLXD_MTU - HEADER - 8u - ITEM)
#define GRANT_BYTES (16u + PLXD_IDS * 8u)
#define BURST 64u
#define SELF(n) ((n)->cfg.local)
#define LEADER(n) ((n)->cfg.leader)
#define AUTHORITY(n) (SELF(n) == LEADER(n))
#define EACH_PEER(n,i) PLXD_EACH(i) if ((i) != SELF(n) && ((n)->cfg.nodes & PLXD_BIT(i)))

typedef struct plxd_filter_s {
    uint64_t filter_seq, filter_time, filter, revision;
    uint64_t deferred_seq, deferred_at, epoch, echoed;
    size_t deferred_len;
    uint8_t deferred[FILTER_MAX];
} plxd_filter_t;

typedef struct plxd_peer_s {
    uint64_t challenge, remote, boot;
    unsigned next_id;
    plxd_map_t send_mask;
    uint64_t hold, waiting[PLXD_ROUTES + 1u];
    uint64_t command[PLXD_ROUTES + 1u], deadline[PLXD_ROUTES + 1u];
    uint64_t resend[PLXD_ROUTES + 1u];
    plxd_map_t known, confirmed; /* remote IDs imported here, local IDs installed there */
    uint8_t local[PLXD_ROUTES + 1u];
    uint64_t hello, echo, last_seen, last_request, request, reply, granted;
    plxd_filter_t filters[PLXD_PAGES];
    uint64_t data_seq, retired[PLXD_ROUTES + 1u], set_floor[PLXD_ROUTES + 1u];
    uint64_t floor[PLXD_ROUTES + 1u], joined[PLXD_ROUTES + 1u];
    uint64_t offer_due[PLXD_ROUTES + 1u];
    unsigned offer_shift[PLXD_ROUTES + 1u];
    uint64_t sent[PLXD_ROUTES + 1u], sent_at[PLXD_ROUTES + 1u];
} plxd_peer_t;

typedef struct plxd_sample_s {
    uint64_t boot, version, applied, age_ns, confirmed;
} plxd_sample_t;

struct plxd_net_s {
    plxd_config_t cfg;
    bool quiet;
    /* Each published entry is immutable through its release RPC. The
     * control thread owns allocation, the worker owns the snapshot. */
    plxd_route_t directory[PLXD_ROUTES + 1u];
    _Atomic uint64_t published[PLXD_PAGES], idle[PLXD_ROUTES + 1u];
    uint64_t retired[PLXD_ROUTES + 1u], epoch[PLXD_PAGES], origin[PLXD_ROUTES + 1u];
    plxd_route_t routes[PLXD_ROUTES + 1u]; /* private worker snapshot */
    plxd_map_t loaded, exports, pending, local_filter;
    plx_shm_topic_t *mapped[PLXD_ROUTES + 1u];
    bool advertise;
    _Atomic bool load_pending;
    plxd_sets_t *sets;
    struct {
        uint64_t boot, id;
        int status;
    } accepted[PLXD_ROUTES + 1u];
    pthread_t thread;
    _Atomic bool stop, failed;
    int event;
    plxd_link_t link;
    plxd_flow_t flow;
    unsigned next_set, next_pub;
    plxd_policy_t policy[PLXD_ROUTES + 1u];
    uint64_t set_wait[PLXD_ROUTES + 1u], stale, held, late;
    plx_ctx_t *ctx;
    plxd_peer_t peers[PLXD_IDS + 1u];
    plxd_sample_t samples[PLXD_ROUTES + 1u];
    /* Private scratch for a single sampling tick, shared across destinations. */
    struct {
        plx_snapshot_t snap;
        int status;
        uint8_t bytes[MAX_SAMPLE];
    } batch[PLXD_ROUTES + 1u];
    uint64_t reads, reused, offers;
    uint64_t boot, seq, now, domain, members, visible;
    uint64_t boots[PLXD_IDS + 1u];
    uint64_t revision, discovered, joins[PLXD_ROUTES + 1u];
    uint64_t discovery_due[PLXD_ROUTES + 1u], load_due[PLXD_ROUTES + 1u];
    uint64_t filter_retry, retry_due[PLXD_ROUTES + 1u];
    uint64_t tx, rx, invalid, errors, expired, denied, drops, duplicates;
    uint64_t packets, bytes, items, skipped, applied, oversize, unconfirmed;
};

/* Pop the next set bit, wrapping at most once around the page table. */
static unsigned plxd_pop(plxd_map_t *m, unsigned cursor)
{
    unsigned first = cursor / 64u, page = first;
    uint64_t word = m->page[first] & (UINT64_MAX << (cursor % 64u));
    while (!word) {
        page = (page + 1u) % PLXD_PAGES;
        word = m->page[page];
        if (page == first && !word) {
            return 0u;
        }
    }
    unsigned id = page * 64u + 1u + (unsigned)__builtin_ctzll(word);
    plxd_remove(m, id);
    return id;
}

static uint64_t plxd_us(void)
{
    struct timespec t;
    uint64_t us = 0u;
    int rv = clock_gettime(CLOCK_MONOTONIC, &t);

    if (rv == 0) {
        us = (uint64_t)t.tv_sec * 1000000u + (uint64_t)t.tv_nsec / 1000u;
    }
    return us;
}

static bool plxd_send(plxd_net_t *n, unsigned id, uint8_t type, uint64_t dest,
                      uint64_t seq, uint8_t *p, size_t body)
{
    bool sent;
    memcpy(p, "PLX1", 4u);
    p[4] = WIRE_VERSION;
    p[5] = type;
    put(p + 6, 0u, 2u);
    put(p + 8, body, 2u);
    p[10] = SELF(n);
    p[11] = id;
    put(p + 12, n->cfg.catalog, 8u);
    put(p + 20, n->peers[id].challenge, 8u);
    put(p + 28, dest, 8u);
    put(p + 36, seq, 8u);
    put(p + 44, n->boot, 8u);
    sent = plxd_flow_send(&n->flow, id, p, HEADER + body, n->now);
    if (sent) {
        n->tx++;
    } else {
        n->errors++;
    }
    return sent;
}

static void plxd_clear_filter(plxd_net_t *n, unsigned id)
{
    plxd_peer_t *p = &n->peers[id];

    n->discovered &= ~PLXD_BIT(id);
    p->known = p->confirmed = (plxd_map_t){0};
    memset(p->filters, 0, sizeof(p->filters));
    memset(p->retired, 0, sizeof(p->retired));
    memset(p->set_floor, 0, sizeof(p->set_floor));
    memset(p->joined, 0, sizeof(p->joined));
    memset(p->offer_due, 0, sizeof(p->offer_due));
    memset(p->offer_shift, 0, sizeof(p->offer_shift));
    memset(p->local, 0, sizeof(p->local));
    unsigned page;
    EACH_PAGE(n, page) {
        (void)plxd_sets_filter(n->sets, id, page, 0u, 0u);
    }
    p->hold = 0u;
    memset(p->waiting, 0, sizeof(p->waiting));
    p->send_mask = (plxd_map_t){0};
    memset(p->sent, 0, sizeof(p->sent));
}

static bool plxd_allowed(const plxd_net_t *n, unsigned id)
{
    const plxd_peer_t *p = &n->peers[id];
    return n->domain && p->last_seen && (n->members & PLXD_BIT(id)) && n->boots[id] == p->boot;
}

/* The pair of HELLO challenges is also the route generation. Only a
 * local loss of admission rotates our challenge. Reflecting a remote
 * rotation back at its sender would cause an endless handshake loop. */
static void plxd_renew_session(plxd_net_t *n, unsigned id)
{
    plxd_peer_t *p = &n->peers[id];

    memset(p, 0, sizeof(*p));
    p->challenge = ++n->seq;
}

/* A follower loses the whole admission view on leader timeout. Peer-to-peer
 * traffic and filter updates can never prolong an authority lease. */
static void plxd_revoke(plxd_net_t *n, unsigned id)
{
    unsigned i;
    n->peers[id].granted = 0u;
    if (AUTHORITY(n) || !LEADER(n)) {
        n->members &= ~PLXD_BIT(id);
        n->boots[id] = 0u;
    } else if (id == LEADER(n)) {
        uint64_t previous = n->members;
        n->members = 0u;
        n->domain = 0u;
        memset(n->boots, 0, sizeof(n->boots));
        EACH_PEER(n, i) {
            if (i != id && (previous & PLXD_BIT(i))) {
                plxd_clear_filter(n, i);
                plxd_renew_session(n, i);
            }
        }
    }
    plxd_clear_filter(n, id);
}

static void plxd_expire(plxd_net_t *n)
{
    unsigned i;
    uint64_t lease = n->cfg.lease_us;
    plxd_peer_t *p;

    EACH_PEER(n, i) {
        p = &n->peers[i];
        if (p->last_seen && n->now - p->last_seen >= lease) {
            fprintf(stderr, "plexusd: partition peer=%u link=down\n", i);
            n->expired++;
            plxd_revoke(n, i);
            plxd_renew_session(n, i);
        } else if (p->granted && n->now - p->granted >= lease) {
            n->expired++;
            plxd_revoke(n, i);
            plxd_renew_session(n, i);
        } else {
            unsigned page;
            EACH_PAGE(n, page) {
                plxd_filter_t *f = &p->filters[page];
                if (f->filter_time && n->now - f->filter_time >= lease) {
                    /* Preserve the installed SET filter until a fresh
                     * filter withdraws it or the peer lease expires. */
                    f->filter_time = p->send_mask.page[page] = 0u;
                }
            }
        }
    }
}

/* The domain configuration fixes ownership. Only initialization evaluates
 * the rules. Peers can discover names in completely different orders. */
static bool plxd_owner(const plxd_config_t *cfg, const char *name, unsigned *owner)
{
    unsigned i;

    *owner = 0u;
    for (i = 0u; i < cfg->rule_count; i++) {
        const plxd_route_t *r = &cfg->rules[i];
        if (plxd_matches(r->name, name)) {
            if (*owner && *owner != r->owner) {
                return false;
            }
            *owner = r->owner;
        }
    }
    return true;
}

static unsigned plxd_local(const plxd_net_t *n, unsigned peer, unsigned wire)
{
    if (!wire || wire > n->cfg.capacity) {
        return 0u;
    }
    return plxd_has(&n->cfg.topics, wire) ? wire : n->peers[peer].local[wire];
}

/* Resolve the first matching rule once when the full name is registered. */
static void plxd_policy(plxd_net_t *n, unsigned topic)
{
    unsigned i;
    for (i = 0u; i < n->cfg.policy_count; i++) {
        const plxd_policy_t *rule = &n->cfg.policies[i];
        if (plxd_matches(rule->name, n->routes[topic].name)) {
            n->policy[topic] = *rule;
            break;
        }
    }
}

/* Map each concrete name once. Never expose a route to the data plane
 * before its mapping and matching SET subscriptions are available. */
static void plxd_load(plxd_net_t *n)
{
    plxd_map_t added = {0};
    unsigned i;
    atomic_store(&n->load_pending, false);
    EACH_PAGE(n, i) {
        added.page[i] = atomic_load(&n->published[i]) & ~n->loaded.page[i];
    }
    while ((i = plxd_pop(&added, 0u))) {
        const plxd_route_t *r = &n->directory[i];
        if (n->now < n->load_due[i]) {
            atomic_store(&n->load_pending, true);
            continue;
        }
        if (plx_topic_init(n->ctx, r->name, 65536u) != PLX_OK) {
            if (!n->load_due[i]) {
                fprintf(stderr, "plexusd: cannot map route %s, retrying\n", r->name);
            }
            atomic_store(&n->load_pending, true);
            n->load_due[i] = n->now + n->cfg.lease_us;
            continue;
        }
        n->mapped[i] = plx_backend_bind(n->ctx, r->name);
        n->routes[i] = *r;
        plxd_policy(n, i);
        plxd_add(&n->loaded, i);
        if (r->owner == SELF(n)) {
            if (n->cfg.reclaim_us) {
                n->origin[i] = ++n->seq;
            }
            plxd_add(&n->exports, i);
            plxd_add(&n->pending, i);
            n->discovery_due[i] = n->now + n->cfg.lease_us;
        }
        fprintf(stderr, "plexusd: route=%u owner=%u name=%s\n", i, r->owner, r->name);
        n->advertise = true;
    }
}

/* Only the startup window waits for peers still joining the domain.
 * A later registration is gated by live peers and its own deadline. */
static void plxd_discover(plxd_net_t *n, bool starting)
{
    plxd_map_t ready = n->pending;
    unsigned i, page;

    EACH_PEER(n, i) {
        if ((starting && (LEADER(n) || (n->cfg.candidates & PLXD_BIT(i)))) || plxd_allowed(n, i)) {
            EACH_PAGE(n, page) {
                ready.page[page] &= n->peers[i].confirmed.page[page];
            }
        }
    }
    EACH_PAGE(n, page) {
        uint64_t pending = n->pending.page[page] & ~ready.page[page];
        while (pending) {
            i = page * 64u + 1u + (unsigned)__builtin_ctzll(pending);
            pending &= pending - 1u;
            if (n->now >= n->discovery_due[i]) {
                plxd_add(&ready, i);
            }
        }
        n->pending.page[page] &= ~ready.page[page];
    }
    if (plxd_any(&ready)) {
        plxd_sets_discovered(n->sets, ready);
    }
}

/* OFFER carries the sender's slot and a full name. The inverse mapping
 * lasts for one peer session. A repeated offer is idempotent. */
static bool plxd_offer(plxd_net_t *n, unsigned id, uint64_t seq, const uint8_t *b, size_t len)
{
    plxd_peer_t *p = &n->peers[id];
    char name[PLX_MAX_TOPIC + 1u] = {0};
    unsigned wire, i, owner;
    size_t start = n->cfg.reclaim_us ? 17u : 9u;
    if (!n->cfg.rule_count || len <= start || len > start + PLX_MAX_TOPIC ||
        !b[8] || b[8] > n->cfg.capacity || plxd_has(&n->cfg.topics, b[8]) || seq <= p->retired[b[8]] ||
        memchr(b + start, 0, len - start)) {
        return false;
    }
    wire = b[8];
    uint64_t origin = n->cfg.reclaim_us ? get(b + 9u, 8u) : p->boot;
    if (n->cfg.reclaim_us && (origin <= p->retired[wire] || origin >= seq)) {
        return false;
    }
    memcpy(name, b + start, len - start);
    if (p->local[wire]) {
        return origin == n->origin[p->local[wire]] && !strcmp(n->routes[p->local[wire]].name, name);
    }
    if (!plx_internal_valid_topic(name, NULL) ||
        !plxd_owner(&n->cfg, name, &owner) || owner != id) {
        return false;
    }
    EACH_ROUTE(i, &n->cfg) {
        if (plxd_has(&n->cfg.topics, i) && !strcmp(n->routes[i].name, name)) {
            return false;
        }
    }
    if (plx_topic_init(n->ctx, name, 65536u) != PLX_OK) {
        return false;
    }
    plxd_load(n);
    EACH_ROUTE(i, &n->cfg) {
        if (n->routes[i].owner == id && !strcmp(n->routes[i].name, name)) {
            if (memchr(p->local + 1u, (int)i, n->cfg.capacity)) {
                return false;
            }
            p->local[wire] = (uint8_t)i;
            n->origin[i] = origin;
            plxd_add(&p->known, wire);
            if (n->cfg.reclaim_us) {
                p->set_floor[wire] = plxd_sets_barrier(n->sets);
            }
            n->advertise = true;
            return true;
        }
    }
    return false;
}

static void plxd_advertise(plxd_net_t *n)
{
    uint8_t buf[PLXD_MTU];
    unsigned i, wire, page;
    uint64_t todo, mask;
    n->advertise = false;
    n->local_filter = plxd_sets_interest(n->sets, &n->revision, n->joins);
    put(buf + HEADER, n->boots[LEADER(n)], 8u);
    EACH_PEER(n, i) {
        plxd_peer_t *p = &n->peers[i];
        if (!plxd_allowed(n, i)) {
            continue;
        }
        EACH_PAGE(n, page) {
            const plxd_filter_t *f = &p->filters[page];
            todo = n->exports.page[page] & ~p->confirmed.page[page];
            if (n->epoch[page] != f->echoed) {
                /* Wait for the peer to invalidate old slot meanings first. */
                size_t off = 9u;
                buf[HEADER + 8u] = (uint8_t)page;
                EACH_PAGE_ROUTE(wire, page) {
                    put(buf + HEADER + off, n->retired[wire], 8u);
                    off += 8u;
                }
                (void)plxd_send(n, i, SLOTS, p->remote, ++n->seq, buf, off);
                todo = 0u;
            }
            while (todo) {
                wire = page * 64u + 1u + (unsigned)__builtin_ctzll(todo);
                size_t len = strlen(n->routes[wire].name);
                unsigned shift = p->offer_shift[wire];
                todo &= todo - 1u;
                if (n->now < p->offer_due[wire]) {
                    continue;
                }
                p->offer_due[wire] = n->now + (n->cfg.tick_us << shift);
                if (shift < 6u) {
                    p->offer_shift[wire]++;
                }
                buf[HEADER + 8u] = (uint8_t)wire;
                size_t start = 9u;
                if (n->cfg.reclaim_us) {
                    put(buf + HEADER + start, n->origin[wire], 8u);
                    start += 8u;
                }
                memcpy(buf + HEADER + start, n->routes[wire].name, len);
                n->offers++;
                (void)plxd_send(n, i, OFFER, p->remote, ++n->seq, buf, start + len);
            }
            mask = n->local_filter.page[page] & n->cfg.topics.page[page];
            todo = p->known.page[page];
            while (todo) {
                wire = page * 64u + 1u + (unsigned)__builtin_ctzll(todo);
                if (plxd_has(&n->local_filter, p->local[wire])) {
                    mask |= SLOT(wire);
                }
                todo &= todo - 1u;
            }
            put(buf + HEADER + 8u, mask, 8u);
            put(buf + HEADER + 16u, n->revision | ((uint64_t)page << PAGE_SHIFT), 8u);
            put(buf + HEADER + FILTER_BYTES, p->known.page[page], 8u);
            size_t off = FILTER_PREFIX;
            todo = mask;
            while (todo) {
                wire = page * 64u + 1u + (unsigned)__builtin_ctzll(todo);
                todo &= todo - 1u;
                put(buf + HEADER + off, n->joins[plxd_local(n, i, wire)], 8u);
                off += 8u;
            }
            if (n->cfg.reclaim_us) {
                put(buf + HEADER + off, f->epoch, 8u);
                off += 8u;
            }
            (void)plxd_send(n, i, FILTER, p->remote, ++n->seq, buf, off);
        }
    }
}

static void plxd_heartbeat(plxd_net_t *n)
{
    unsigned i;
    uint8_t buf[PLXD_MTU];
    plxd_peer_t *p;

    EACH_PEER(n, i) {
        p = &n->peers[i];
        if (!n->flow.hop[i]) {
            continue;
        }
        p->hello = ++n->seq;
        buf[HEADER] = WIRE_VERSION;
        buf[HEADER + 1u] = WIRE_VERSION;
        (void)plxd_send(n, i, HELLO, 0, p->hello, buf, 2u);
        if (!p->last_seen) {
            continue;
        }
        if (i == LEADER(n)) {
            p->request = ++n->seq;
            put(buf + HEADER, n->cfg.domains, 8u);
            (void)plxd_send(n, i, ADMIT, p->remote, p->request, buf, 8u);
        }
    }
}

/* Only the configured authority decides. Send a complete view, including
 * boot IDs, so a restarting third node cannot inherit its predecessor's grant. */
static void plxd_admit(plxd_net_t *n, unsigned id, uint64_t seq, uint64_t mask)
{
    plxd_peer_t *p = &n->peers[id];
    uint8_t buf[PLXD_MTU];
    unsigned i;
    uint64_t domain = n->cfg.domains & mask;

    p->last_request = seq;
    if (domain) {
        p->granted = n->now;
        n->members |= PLXD_BIT(id);
        n->boots[id] = p->boot;
    } else {
        n->denied++;
        plxd_revoke(n, id);
    }
    put(buf + HEADER, domain, 8u);
    put(buf + HEADER + 8u, domain ? n->members : 0u, 8u);
    PLXD_EACH(i) {
        put(buf + HEADER + 8u + 8u * i, domain ? n->boots[i] : 0u, 8u);
    }
    (void)plxd_send(n, id, GRANT, p->remote, seq, buf, GRANT_BYTES);
}

static bool plxd_accept_view(plxd_net_t *n, uint64_t seq, const uint8_t *body)
{
    plxd_peer_t *leader = &n->peers[LEADER(n)];
    uint64_t domain = get(body, 8u), members = get(body + 8u, 8u);
    uint64_t boots[PLXD_IDS + 1u] = {0};
    unsigned i;
    bool ok = false;

    if (!leader->request || seq != leader->request || seq <= leader->reply) {
        goto out;
    }
    leader->reply = seq;
    PLXD_EACH(i) {
        boots[i] = get(body + 8u + 8u * i, 8u);
        if (!!(members & PLXD_BIT(i)) != !!boots[i]) {
            goto reject;
        }
    }
    if (!(domain & n->cfg.domains) || (domain & (domain - 1u)) || (members & ~n->cfg.nodes) ||
        boots[SELF(n)] != n->boot || boots[LEADER(n)] != leader->boot) {
        goto reject;
    }
    EACH_PEER(n, i) {
        if (boots[i] != n->boots[i]) {
            plxd_clear_filter(n, i);
            if (n->boots[i]) {
                plxd_renew_session(n, i);
            }
        }
    }
    n->members = members;
    n->domain = domain;
    memcpy(n->boots, boots, sizeof(boots));
    leader->granted = n->now;
    ok = true;
    goto out;
reject:
    n->denied++;
    if (n->domain) {
        plxd_renew_session(n, LEADER(n));
    }
    plxd_revoke(n, LEADER(n));
out:
    return ok;
}

/* Small samples keep both integers lossless. The width fields encode
 * 1..8 little-endian bytes each. A zero flag always selects the v3 layout. */
static unsigned plxd_width(uint64_t value)
{
    return 8u - (unsigned)__builtin_clzll(value | 1u) / 8u;
}

static size_t plxd_encode_item(uint8_t *head, unsigned topic, const plx_snapshot_t *snap,
                               bool compact)
{
    unsigned v, a;

    head[0] = (uint8_t)topic;
    if (compact && snap->len <= UINT8_MAX) {
        v = plxd_width(snap->version);
        a = plxd_width(snap->age_ns);
        head[1] = (uint8_t)(0x80u | ((v - 1u) << 3u) | (a - 1u));
        head[2] = (uint8_t)snap->len;
        put(head + 3u, snap->version, v);
        put(head + 3u + v, snap->age_ns, a);
        return 3u + v + a;
    }
    head[1] = 0u;
    put(head + 2u, snap->len, 2u);
    put(head + 4u, snap->version, 8u);
    put(head + 12u, snap->age_ns, 8u);
    return ITEM;
}

typedef struct plxd_item_s {
    uint64_t version, age;
    const uint8_t *data;
    unsigned topic, size;
} plxd_item_t;

/* The same daemon can recreate a name with version 1 while a remote
 * subscriber retains the old high watermark across a partition. */
static uint64_t plxd_origin(const plxd_net_t *n, unsigned peer, unsigned route)
{
    return n->origin[route] ? n->origin[route] : n->peers[peer].boot;
}

/* Validate all item boundaries and owners before applying any item. */
static bool plxd_receive_samples(plxd_net_t *n, unsigned id, uint64_t seq, const uint8_t *b, size_t len)
{
    plxd_item_t items[PLXD_ROUTES], *item;
    unsigned topic, flags, v, a, head, count = 0u, i;
    uint64_t ver;
    plxd_map_t seen = {0};
    plxd_sample_t *sample;
    plx_shm_topic_t *entry;
    plxd_peer_t *peer = &n->peers[id];
    bool ok = false;

    if (!n->cfg.sync_us || !len) {
        goto out;
    }
    while (len) {
        if (len < 3u || count == n->cfg.capacity) {
            goto out;
        }
        topic = plxd_local(n, id, b[0]);
        if (!topic || topic > n->cfg.capacity || n->routes[topic].owner != id || plxd_has(&seen, topic) ||
            seq <= peer->retired[b[0]]) {
            goto out;
        }
        plxd_add(&seen, topic);
        item = &items[count++];
        item->topic = topic;
        flags = b[1];
        if (!flags && len >= ITEM) {
            head = ITEM;
            item->size = (unsigned)get(b + 2u, 2u);
            item->version = get(b + 4u, 8u);
            item->age = get(b + 12u, 8u);
        } else if (n->cfg.compact && (flags & 0xc0u) == 0x80u) {
            v = 1u + ((flags >> 3u) & 7u);
            a = 1u + (flags & 7u);
            head = 3u + v + a;
            if (len < head) {
                goto out;
            }
            item->size = b[2];
            item->version = get(b + 3u, v);
            item->age = get(b + 3u + v, a);
        } else {
            goto out;
        }
        if (!item->version || item->size > len - head) {
            goto out;
        }
        item->data = b + head;
        b += head + item->size;
        len -= head + item->size;
    }
    for (i = 0u; i < count; i++) {
        item = &items[i];
        topic = item->topic;
        entry = n->mapped[topic];
        if (!plx_backend_interested(n->ctx, entry)) {
            continue;
        }
        sample = &n->samples[topic];
        ver = item->version;
        uint64_t origin = plxd_origin(n, id, topic);
        if (sample->boot == origin && ver <= sample->version) {
            n->duplicates++;
            if (ver == sample->version) {
                sample->confirmed = n->now;
            }
            continue;
        }
        n->ctx->shm.age_ns = item->age;
        n->ctx->shm.source_version = ver;
        n->ctx->shm.source_boot = origin;
        if (plx_backend_publish_entry(n->ctx, entry, item->data, item->size) != PLX_OK) {
            n->drops++;
            continue;
        }
        sample->version = ver;
        sample->boot = origin;
        sample->age_ns = n->ctx->shm.age_ns;
        sample->applied = n->now;
        sample->confirmed = n->now;
        n->applied++;
    }
    ok = true;
out:
    return ok;
}

/* One static owner per topic and one outstanding source operation. Cache the
 * last acceptance even after local callbacks finish, so a lost ACK is harmless. */
#define SET_PREFIX 20u
#define SET_RETRY_US 20000u
_Static_assert(HEADER + SET_PREFIX + PLX_SET_REMOTE_MAX <= PLXD_MTU, "SET datagram fits");

static bool plxd_receive_set(plxd_net_t *n, unsigned peer, unsigned type, uint64_t id,
                             uint8_t *buf, size_t len)
{
    uint8_t *body = buf + HEADER;
    unsigned route, owner;
    int status;
    bool ok = false;

    if (len < SET_PREFIX || len > SET_PREFIX + PLX_SET_REMOTE_MAX ||
        get(body + 10u, 2u) != len - SET_PREFIX || !get(body + 12u, 8u)) {
        goto out;
    }
    route = body[8];
    if (!route || route > n->cfg.capacity) {
        goto out;
    }
    if (type == SET || type == RETIRE) {
        if (get(body + 12u, 8u) < n->peers[peer].set_floor[route]) {
            return false;
        }
        route = plxd_local(n, peer, route);
        if (!route) {
            return false;
        }
    }
    owner = n->routes[route].owner;
    if (type == SET_ACK && owner == SELF(n) && len == SET_PREFIX) {
        status = -(int)body[9];
        if (status == PLX_OK || status == PLX_ERR_BUSY || status == PLX_ERR_NOTFOUND ||
            status == PLX_ERR_NOMEM) {
            if (plxd_sets_ack(n->sets, route, peer, id, get(body + 12u, 8u), status) &&
                status == PLX_ERR_BUSY) {
                /* A live queue reporting backpressure is making contact. */
                n->peers[peer].deadline[route] = n->now + n->cfg.lease_us;
            }
            ok = true;
        }
    } else if (type == RETIRE && owner == peer && !body[9] && len == SET_PREFIX) {
        /* Best effort only. Never undo a command already taken over. */
        if (n->accepted[route].boot != n->peers[peer].boot || id > n->accepted[route].id) {
            n->accepted[route].boot = n->peers[peer].boot;
            n->accepted[route].id = id;
            n->accepted[route].status = PLX_ERR_NOTFOUND;
        }
        ok = true;
    } else if (type == SET && owner == peer && !body[9]) {
        if (n->accepted[route].boot != n->peers[peer].boot || id > n->accepted[route].id) {
            status = plxd_sets_take(n->sets, route, get(body + 12u, 8u),
                                    body + SET_PREFIX, len - SET_PREFIX);
            /* A full inbox is transient. Retry this same ID after space opens. */
            if (status != PLX_ERR_BUSY) {
                n->accepted[route].boot = n->peers[peer].boot;
                n->accepted[route].id = id;
                n->accepted[route].status = status;
            }
        } else if (id < n->accepted[route].id) {
            goto out;
        } else {
            status = n->accepted[route].status;
        }
        body[9] = (uint8_t)-status;
        put(body + 10u, 0u, 2u);
        (void)plxd_send(n, peer, SET_ACK, n->peers[peer].remote, id, buf, SET_PREFIX);
        ok = true;
    }
out:
    return ok;
}

typedef struct plxd_choice_s {
    unsigned route, priority;
    uint64_t overdue;
} plxd_choice_t;

/* Work in round-robin order for ties. Aging bounds starvation even for
 * best effort topics. Timers never grant extra egress bandwidth. */
static unsigned plxd_order(plxd_net_t *n, plxd_peer_t *p, plxd_map_t mask, unsigned cursor,
                           plxd_choice_t *list)
{
    unsigned count = 0u, pos, i;
    uint64_t due, *wait = p ? p->waiting : n->set_wait;

    while ((i = plxd_pop(&mask, cursor))) {
        plxd_choice_t c = {.route = i, .priority = n->policy[i].priority};
        pos = count++;
        if (n->cfg.policy_count) {
            if (!wait[i]) {
                wait[i] = n->now;
            }
            due = wait[i] + 1000000u;
            if (p && n->policy[i].interval) {
                due = (p->sent_at[i] ? p->sent_at[i] : wait[i]) + n->policy[i].interval;
            }
            c.overdue = n->now >= due ? n->now - due + 1u : 0u;
            while (pos && (list[pos - 1u].overdue < c.overdue ||
                   (list[pos - 1u].overdue == c.overdue && list[pos - 1u].priority < c.priority))) {
                list[pos] = list[pos - 1u];
                pos--;
            }
        }
        list[pos] = c;
    }
    return count;
}

/* SET keeps its own delivery ID and target set. Bandwidth deferral before
 * the first attempt does not consume that target's acknowledgement lease. */
static uint64_t plxd_send_sets(plxd_net_t *n, plxd_map_t active, plxd_map_t fresh)
{
    uint8_t buf[PLXD_MTU];
    plxd_set_tx_t tx;
    plxd_peer_t *p;
    uint64_t retry = UINT64_MAX, due;
    plxd_choice_t list[PLXD_ROUTES];
    unsigned route, peer, k, count = plxd_order(n, NULL, active, n->next_set, list);

    for (k = 0u; k < count; k++) {
        route = list[k].route;
        if (!plxd_has(&fresh, route) && n->retry_due[route] > n->now) {
            if (n->retry_due[route] < retry) {
                retry = n->retry_due[route];
            }
            continue;
        }
        if (!plxd_sets_send(n->sets, route, &tx)) {
            continue;
        }
        n->retry_due[route] = UINT64_MAX;
        put(buf + HEADER, n->boots[LEADER(n)], 8u);
        buf[HEADER + 8u] = (uint8_t)route;
        buf[HEADER + 9u] = 0u;
        memcpy(buf + HEADER + SET_PREFIX, tx.data, tx.len);
        while (tx.targets) {
            peer = 1u + (unsigned)__builtin_ctzll(tx.targets);
            tx.targets &= tx.targets - 1u;
            p = &n->peers[peer];
            if (p->command[route] != tx.id) {
                p->command[route] = tx.id;
                p->deadline[route] = p->resend[route] = 0u;
            }
            put(buf + HEADER + 12u, tx.revisions[peer], 8u);
            if (p->deadline[route] && n->now >= p->deadline[route]) {
                if (plxd_sets_ack(n->sets, route, peer, tx.id, tx.revisions[peer],
                                  PLX_ERR_DELIVERY)) {
                    n->unconfirmed++;
                    if (plxd_allowed(n, peer)) {
                        put(buf + HEADER + 10u, 0u, 2u);
                        (void)plxd_send(n, peer, RETIRE, p->remote, tx.id, buf, SET_PREFIX);
                    }
                }
                continue;
            }
            due = plxd_flow_due(&n->flow, peer, false);
            if (due < p->resend[route]) {
                due = p->resend[route];
            }
            if (due <= n->now) {
                if (!p->deadline[route]) {
                    p->deadline[route] = n->now + n->cfg.lease_us;
                }
                if (plxd_allowed(n, peer)) {
                    put(buf + HEADER + 10u, tx.len, 2u);
                    (void)plxd_send(n, peer, SET, p->remote, tx.id, buf, SET_PREFIX + tx.len);
                    n->set_wait[route] = 0u;
                    n->next_set = route % n->cfg.capacity;
                }
                due = p->resend[route] = n->now + SET_RETRY_US;
            } else if (due > p->resend[route]) {
                n->flow.delayed++;
                /* A switch can replace this bottleneck before the slot opens. */
                if (due > n->now + n->cfg.tick_us) {
                    due = n->now + n->cfg.tick_us;
                }
            }
            if (p->deadline[route] && due > p->deadline[route]) {
                due = p->deadline[route];
            }
            if (due < n->retry_due[route]) {
                n->retry_due[route] = due;
            }
            if (due < retry) {
                retry = due;
            }
        }
    }
    return retry;
}

/* The global revision snapshots SET membership. A PUB cutoff belongs to
 * one topic's registration, independently of other filter changes. */
static bool plxd_receive_filter(plxd_net_t *n, unsigned id, uint64_t seq, uint8_t *buf, size_t len)
{
    plxd_peer_t *p = &n->peers[id];
    uint8_t *b = buf + HEADER;
    uint64_t filter = get(b + 8u, 8u), revision = get(b + 16u, 8u), owned = 0u;
    uint64_t confirmed = get(b + FILTER_BYTES, 8u);
    uint64_t joins[PLXD_ROUTES + 1u] = {0};
    size_t off = FILTER_PREFIX;
    unsigned i;

    unsigned page = (unsigned)(revision >> PAGE_SHIFT);
    plxd_filter_t *f = &p->filters[page];
    size_t tail = n->cfg.reclaim_us ? 8u : 0u;
    revision &= REV_MASK;
    if (page >= n->cfg.pages || !revision || revision < f->revision ||
        seq <= f->filter_seq || seq < f->deferred_seq ||
        (confirmed & ~n->exports.page[page]) ||
        (filter & ~(n->cfg.topics.page[page] | confirmed)) ||
        len != FILTER_PREFIX + 8u * (size_t)__builtin_popcountll(filter) + tail ||
        (tail && get(b + len - tail, 8u) != n->epoch[page])) {
        return false;
    }
    EACH_PAGE_ROUTE(i, page) {
        if (filter & SLOT(i)) {
            joins[i] = get(b + off, 8u);
            if (!joins[i] || joins[i] > revision) {
                return false;
            }
            off += 8u;
        }
    }
    if ((f->revision != revision || p->confirmed.page[page] != confirmed || f->filter != filter) &&
        !plxd_sets_filter(n->sets, id, page, filter, revision)) {
        /* Preserve the newest full snapshot while a local SET is reserved.
         * Do not advance filter_seq or confirm discovery before installation. */
        if (f->deferred_seq != seq) {
            f->deferred_seq = seq;
            f->deferred_len = len;
            f->deferred_at = n->now;
            memcpy(f->deferred, b, len);
        }
        if (!n->filter_retry) {
            n->filter_retry = n->now + 1000u;
        }
        return true;
    }
    f->deferred_seq = 0u;
    f->filter_seq = seq;
    off = FILTER_BYTES;
    EACH_PAGE_ROUTE(i, page) {
        if ((filter ^ f->filter) & SLOT(i)) {
            p->sent[i] = p->sent_at[i] = p->waiting[i] = 0u;
        }
        if (joins[i] && n->routes[i].owner == SELF(n)) {
            owned |= SLOT(i);
            if (p->joined[i] != joins[i]) {
                p->joined[i] = joins[i];
                p->floor[i] = plx_backend_committed(n->mapped[i]);
            }
            put(b + off, joins[i], 8u);
            put(b + off + 8u, p->floor[i], 8u);
            off += RECEIPT_ITEM;
        }
    }
    p->confirmed.page[page] = confirmed;
    f->revision = revision;
    f->filter_time = n->now;
    p->send_mask.page[page] = owned;
    f->echoed = n->epoch[page];
    f->filter = filter;
    bool complete = true;
    for (i = 0u; i < n->cfg.pages; i++) {
        complete &= p->filters[i].filter_seq != 0u;
    }
    if (complete) {
        n->discovered |= PLXD_BIT(id);
    }
    if (owned) {
        put(b + 8u, owned, 8u);
        if (tail) {
            put(b + off, n->epoch[page], tail);
            off += tail;
        }
        (void)plxd_send(n, id, FILTER_ACK, p->remote, seq, buf, off);
    }
    return true;
}

static void plxd_retry_filters(plxd_net_t *n)
{
    unsigned i;
    uint8_t buf[PLXD_MTU];

    n->filter_retry = 0u;
    EACH_PEER(n, i) {
        unsigned page;
        EACH_PAGE(n, page) {
            plxd_filter_t *f = &n->peers[i].filters[page];
            if (f->deferred_seq) {
                if (!plxd_allowed(n, i) || n->now - f->deferred_at >= n->cfg.lease_us) {
                    f->deferred_seq = 0u;
                    continue;
                }
                memcpy(buf + HEADER, f->deferred, f->deferred_len);
                if (!plxd_receive_filter(n, i, f->deferred_seq, buf, f->deferred_len)) {
                    f->deferred_seq = 0u;
                }
            }
        }
    }
}

static bool plxd_receive_confirmation(plxd_net_t *n, unsigned id, const uint8_t *b, size_t len)
{
    uint64_t mask = get(b + 8u, 8u), revision = get(b + 16u, 8u);
    unsigned i;
    size_t off = FILTER_BYTES;

    unsigned page = (unsigned)(revision >> PAGE_SHIFT);
    size_t tail = n->cfg.reclaim_us ? 8u : 0u;
    revision &= REV_MASK;
    if (page >= n->cfg.pages || !mask || !revision || revision > n->revision ||
        (mask & ~(n->cfg.topics.page[page] | n->peers[id].known.page[page])) ||
        len != FILTER_BYTES + RECEIPT_ITEM * (size_t)__builtin_popcountll(mask) + tail ||
        (tail && get(b + len - tail, 8u) != n->peers[id].filters[page].epoch)) {
        return false;
    }
    EACH_PAGE_ROUTE(i, page) {
        if (mask & SLOT(i)) {
            unsigned route = plxd_local(n, id, i);
            uint64_t join = get(b + off, 8u);
            if (!route || n->routes[route].owner != id || !join || join > revision ||
                join > n->joins[route]) {
                return false;
            }
            off += RECEIPT_ITEM;
        }
    }
    off = FILTER_BYTES;
    EACH_PAGE_ROUTE(i, page) {
        if (mask & SLOT(i)) {
            unsigned route = plxd_local(n, id, i);
            plxd_sets_confirm(n->sets, route, get(b + off, 8u),
                              plxd_origin(n, id, route), get(b + off + 8u, 8u));
            off += RECEIPT_ITEM;
        }
    }
    return true;
}

/* Each page carries a cumulative retirement watermark per source ID.
 * Keep other live routes, including outstanding commands, uninterrupted. */
static bool plxd_slots(plxd_net_t *n, unsigned id, uint64_t seq, const uint8_t *b, size_t len)
{
    plxd_peer_t *p = &n->peers[id];
    unsigned page, wire;
    uint64_t epoch = 0u, retired;
    size_t off = 9u;

    if (!n->cfg.reclaim_us || len < off || b[8] >= n->cfg.pages) {
        return false;
    }
    page = b[8];
    EACH_PAGE_ROUTE(wire, page) {
        if (len < off + 8u) {
            return false;
        }
        retired = get(b + off, 8u);
        if (retired >= seq || retired < p->retired[wire] ||
            (retired && (wire > n->cfg.capacity || plxd_has(&n->cfg.topics, wire)))) {
            return false;
        }
        if (retired > epoch) {
            epoch = retired;
        }
        off += 8u;
    }
    if (!epoch || off != len) {
        return false;
    }
    off = 9u;
    EACH_PAGE_ROUTE(wire, page) {
        retired = get(b + off, 8u);
        if (retired > p->retired[wire]) {
            p->retired[wire] = retired;
            p->local[wire] = 0u;
            plxd_remove(&p->known, wire);
        }
        off += 8u;
    }
    p->filters[page].epoch = epoch;
    n->advertise = true;
    return true;
}

static bool plxd_dispatch(plxd_net_t *n, unsigned id, uint8_t *buf, size_t size)
{
    plxd_peer_t *p;
    uint8_t *b;
    uint64_t sender, dest, seq, boot;
    unsigned type;
    size_t len;
    enum plxd_ingress action;
    bool ok = false;
    bool admitted = false;

    if (size >= HEADER && buf[11] != SELF(n) && buf[11] && buf[11] <= PLXD_IDS &&
        buf[10] && buf[10] <= PLXD_IDS) {
        /* Bootstrap messages can cross an unadmitted path. Applications
         * require the relay's live grant for both end-to-end identities. */
        admitted = plxd_allowed(n, buf[10]) && plxd_allowed(n, buf[11]) &&
                   n->boots[buf[10]] == get(buf + 44u, 8u);
    }

    action = plxd_flow_input(&n->flow, &id, buf, size, n->now, admitted);
    if (action != PLXD_LOCAL) {
        return action == PLXD_HANDLED;
    }
    p = &n->peers[id];
    b = buf + HEADER;
    type = buf[5];
    sender = get(buf + 20, 8u);
    dest = get(buf + 28, 8u);
    seq = get(buf + 36, 8u);
    boot = get(buf + 44, 8u);
    len = size - HEADER;
    if (!sender || !seq || !boot) {
        goto out;
    }
    if (type == HELLO && !dest && len == 2u && b[0] == WIRE_VERSION && b[1] >= WIRE_VERSION) {
        b[0] = WIRE_VERSION;
        ok = plxd_send(n, id, WELCOME, sender, seq, buf, 1u);
        goto out;
    }
    if (dest != p->challenge) {
        goto out;
    }
    if (type == WELCOME && len == 1u && b[0] == WIRE_VERSION && seq == p->hello && seq > p->echo) {
        if (p->remote != sender || p->boot != boot) {
            plxd_revoke(n, id);
            p->last_request = p->reply = p->request = p->data_seq = 0u;
            p->remote = sender;
            p->boot = boot;
            fprintf(stderr, "plexusd: peer=%u link=up boot=%" PRIx64 "\n", id, boot);
        }
        if (!LEADER(n)) {
            n->members |= PLXD_BIT(id);
            n->boots[id] = boot;
        }
        p->echo = seq;
        p->last_seen = n->now;
        ok = true;
        goto out;
    }
    if (!p->last_seen || p->remote != sender || p->boot != boot) {
        goto out;
    }
    if (type == ADMIT && AUTHORITY(n) && len == 8u && seq > p->last_request) {
        plxd_admit(n, id, seq, get(b, 8u));
        ok = true;
    } else if (type == GRANT && id == LEADER(n) && len == GRANT_BYTES) {
        ok = plxd_accept_view(n, seq, b);
    } else if (plxd_allowed(n, id) && len >= 8u && get(b, 8u) == n->boots[LEADER(n)]) {
        if (type == SLOTS) {
            ok = plxd_slots(n, id, seq, b, len);
        } else if (type == OFFER) {
            ok = plxd_offer(n, id, seq, b, len);
        } else if (type == FILTER && len >= FILTER_PREFIX) {
            ok = plxd_receive_filter(n, id, seq, buf, len);
        } else if (type == FILTER_ACK && len >= FILTER_BYTES) {
            ok = plxd_receive_confirmation(n, id, b, len);
        } else if (type == SET || type == SET_ACK || type == RETIRE) {
            ok = plxd_receive_set(n, id, type, seq, buf, len);
        } else if (type == EXT && seq > p->data_seq) {
            ok = plxd_receive_samples(n, id, seq, b + 8u, len - 8u);
            if (ok) {
                p->data_seq = seq;
            }
        }
    }
out:
    return ok;
}

/* Commit send cursors only when the transport takes ownership. */
static void plxd_flush(plxd_net_t *n, unsigned id, uint8_t *buf, size_t used, plxd_map_t packed)
{
    unsigned topic;
    plxd_peer_t *p = &n->peers[id];
    uint64_t ver;

    if (plxd_send(n, id, EXT, p->remote, ++n->seq, buf, used - HEADER)) {
        n->next_pub = id % PLXD_IDS;
        n->packets++;
        n->bytes += used;
        while ((topic = plxd_pop(&packed, 0u))) {
            ver = n->batch[topic].snap.version;
            if (p->sent[topic] && ver > p->sent[topic]) {
                n->skipped += ver - p->sent[topic] - 1u;
            }
            if (p->sent_at[topic] && n->policy[topic].interval &&
                n->now - p->sent_at[topic] > n->policy[topic].interval + n->cfg.sync_us) {
                n->late++;
            }
            p->waiting[topic] = 0u;
            p->sent[topic] = ver;
            p->sent_at[topic] = n->now;
            n->items++;
        }
    }
}

/* Hold only a partial packet. The timer belongs to the first sample, so
 * subsequent updates cannot extend it. Always sample again at flush time. */
static bool plxd_hold(plxd_net_t *n, unsigned id, size_t used, uint64_t deadline, bool full)
{
    plxd_peer_t *p = &n->peers[id];
    const plxd_path_t *path = &n->flow.paths[id][n->flow.hop[id] != id];
    uint64_t window = n->cfg.window_us;

    if (window && !full && used > HEADER + 8u && used < PLXD_MTU * 3u / 4u) {
        /* Spend more time filling packets on lossy or slow paths. */
        if (!path->penalty && (!path->kbps || path->kbps >= 10000u)) {
            window /= 2u;
        }
        if (!p->hold || p->hold > n->now + window) {
            p->hold = n->now + window;
        }
        if (n->now + n->cfg.sync_us <= p->hold && n->now + n->cfg.sync_us < deadline) {
            n->held++;
            return true;
        }
    }
    p->hold = 0u;
    return false;
}

/* No pending FIFO. Re-sample at each tick, including after backpressure.
 * One packet per peer per tick; rotate the starting topic after a full frame. */
static void plxd_sync(plxd_net_t *n, uint64_t hops)
{
    unsigned i, j;
    size_t used, head;
    plxd_map_t packed, sampled = {0};
    uint8_t buf[PLXD_MTU], prefix[ITEM];
    plxd_peer_t *p;
    plx_snapshot_t *snap;
    plxd_choice_t list[PLXD_ROUTES];
    unsigned k, count;
    bool full;
    uint64_t deadline, due, refresh, above, peers = n->cfg.nodes & ~PLXD_BIT(SELF(n));
    int rv;

    while (peers) {
        above = peers & (UINT64_MAX << n->next_pub);
        i = 1u + (unsigned)__builtin_ctzll(above ? above : peers);
        peers &= ~PLXD_BIT(i);
        p = &n->peers[i];
        if (!n->flow.hop[i] || !(hops & PLXD_BIT(n->flow.hop[i])) || !plxd_allowed(n, i) || !plxd_any(&p->send_mask) ||
            n->now < plxd_flow_due(&n->flow, i, true)) {
            continue;
        }
        put(buf + HEADER, n->boots[LEADER(n)], 8u);
        used = HEADER + 8u;
        packed = (plxd_map_t){0};
        deadline = UINT64_MAX;
        full = false;
        count = plxd_order(n, p, p->send_mask, p->next_id, list);
        for (k = 0u; k < count; k++) {
            j = list[k].route;
            const plxd_policy_t *rule = &n->policy[j];
            refresh = rule->interval && rule->interval < n->cfg.refresh_us ?
                      rule->interval : n->cfg.refresh_us;
            snap = &n->batch[j].snap;
            if (!plxd_has(&sampled, j)) {
                /* Skip unchanged slots before paying for a full snapshot.
                 * The normal post-copy validation still decides what to send. */
                if (p->sent[j] && n->now - p->sent_at[j] < refresh &&
                    plx_backend_committed(n->mapped[j]) == p->sent[j]) {
                    p->waiting[j] = 0u;
                    continue;
                }
                n->batch[j].status = plx_backend_snapshot_entry(n->ctx, n->mapped[j],
                                                               n->batch[j].bytes, MAX_SAMPLE, snap);
                plxd_add(&sampled, j);
                n->reads++;
            } else {
                n->reused++;
            }
            rv = n->batch[j].status;
            if (rv == PLX_ERR_LIMIT) {
                n->oversize++;
                p->waiting[j] = 0u;
                continue;
            }
            if (rv != PLX_OK || (snap->version == p->sent[j] && n->now - p->sent_at[j] < refresh)) {
                p->waiting[j] = 0u;
                continue;
            }
            if (rule->max_age && snap->age_ns >= rule->max_age * 1000u) {
                n->stale++;
                p->waiting[j] = 0u;
                continue;
            }
            if (rule->max_age) {
                due = n->now + rule->max_age - snap->age_ns / 1000u;
                if (due < deadline) {
                    deadline = due;
                }
            }
            if (rule->interval) {
                due = (p->sent_at[j] ? p->sent_at[j] : p->waiting[j]) + rule->interval;
                if (due < deadline) {
                    deadline = due;
                }
            }
            head = plxd_encode_item(prefix, j, snap, n->cfg.compact);
            if (used + head + snap->len > sizeof(buf)) {
                full = true;
                p->next_id = j - 1u;
                break;
            }
            memcpy(buf + used, prefix, head);
            memcpy(buf + used + head, n->batch[j].bytes, snap->len);
            used += head + snap->len;
            plxd_add(&packed, j);
        }
        if (!plxd_hold(n, i, used, deadline, full) && used > HEADER + 8u) {
            plxd_flush(n, i, buf, used, packed);
        }
    }
}

static void plxd_report(plxd_net_t *n)
{
    unsigned i;
    plxd_peer_t *p;
    plxd_sample_t *sample;

    if (n->quiet) {
        return;
    }
    fprintf(stderr, "plexusd: net node=%u domain=%" PRIx64 " members=%" PRIx64
            " interest=%" PRIx64 " tx=%" PRIu64 " rx=%" PRIu64 " invalid=%" PRIu64
            " denied=%" PRIu64 " expired=%" PRIu64 " errors=%" PRIu64 " drops=%" PRIu64
            " packets=%" PRIu64 " bytes=%" PRIu64 " items=%" PRIu64 " skipped=%" PRIu64
            " applied=%" PRIu64 " duplicate=%" PRIu64 " oversize=%" PRIu64 " unconfirmed=%" PRIu64
            " reads=%" PRIu64 " reused=%" PRIu64 " offers=%" PRIu64
            " forwarded=%" PRIu64 " congested=%" PRIu64 " delayed=%" PRIu64 " switches=%" PRIu64 "\n",
            SELF(n), n->domain, n->members, n->local_filter.page[0], n->tx, n->rx, n->invalid,
            n->denied, n->expired, n->errors, n->drops, n->packets, n->bytes, n->items,
            n->skipped, n->applied, n->duplicates, n->oversize, n->unconfirmed, n->reads, n->reused, n->offers,
            n->flow.forwarded, n->flow.congested, n->flow.delayed, n->flow.switches);
    if (n->cfg.policy_count || n->cfg.window_us) {
        fprintf(stderr, "plexusd: scheduler stale=%" PRIu64 " held=%" PRIu64 " late=%" PRIu64 "\n",
                n->stale, n->held, n->late);
    }
    if (n->cfg.mesh) {
        const plxd_mesh_t *m = &n->flow.mesh;
        fprintf(stderr, "plexusd: neighbors=%" PRIx64 " lsa=%" PRIu64 " duplicate_lsa=%" PRIu64
                " flooded=%" PRIu64 " paths_changed=%" PRIu64 "\n",
                m->rows[SELF(n)].mask, m->unique, m->duplicate, m->floods, m->changes);
    }
    EACH_PEER(n, i) {
        p = &n->peers[i];
        if (!LEADER(n) && !p->last_seen && !n->flow.hop[i] &&
            !((n->cfg.candidates | n->link.dynamic) & PLXD_BIT(i))) {
            continue;
        }
        plxd_flow_report(&n->flow, i);
        fprintf(stderr, "plexusd: peer=%u up=%u allowed=%u filter=%" PRIx64 " echo_age_us=%" PRIu64 "\n",
                i, !!p->last_seen, plxd_allowed(n, i), p->filters[0].filter,
                p->last_seen ? n->now - p->last_seen : 0u);
        for (unsigned page = 1u; page < n->cfg.pages; page++) {
            fprintf(stderr, "plexusd: peer=%u page=%u filter=%" PRIx64 " interest=%" PRIx64
                    " confirmed=%" PRIx64 "\n", i, page, p->filters[page].filter,
                    n->local_filter.page[page], p->confirmed.page[page]);
        }
    }
    EACH_ROUTE(i, &n->cfg) {
        sample = &n->samples[i];
        if (sample->applied) {
            fprintf(stderr, "plexusd: topic=%s source_version=%" PRIu64
                    " age_us=%" PRIu64 " confirmed_us=%" PRIu64 "\n", n->routes[i].name,
                    sample->version, sample->age_ns / 1000u + n->now - sample->applied,
                    n->now - sample->confirmed);
        }
    }
}

/* The worker is the only reader of its mapping, and only the control
 * thread can free the record. The release RPC bridges those two facts. */
static void plxd_reclaim(plxd_net_t *n)
{
    plxd_map_t todo = n->loaded;
    unsigned i, peer;

    while ((i = plxd_pop(&todo, 0u))) {
        uint64_t idle = atomic_load(&n->idle[i]);
        unsigned owner = n->routes[i].owner;
        if (!idle || n->now < idle + n->cfg.reclaim_us ||
            (owner != SELF(n) && memchr(n->peers[owner].local + 1u, (int)i, n->cfg.capacity))) {
            continue;
        }
        if (owner == SELF(n)) {
            bool pinned = false;
            EACH_PEER(n, peer) {
                if (n->peers[peer].filters[PAGE(i)].filter & SLOT(i)) {
                    pinned = true;
                    break;
                }
            }
            if (pinned) {
                continue;
            }
        }
        if (!plx_backend_release_route(n->ctx, n->mapped[i], idle)) {
            continue;
        }
        if (owner == SELF(n)) {
            n->epoch[PAGE(i)] = n->retired[i] = ++n->seq;
            EACH_PEER(n, peer) {
                plxd_peer_t *p = &n->peers[peer];
                plxd_remove(&p->confirmed, i);
                plxd_remove(&p->send_mask, i);
                p->filters[PAGE(i)].filter &= ~SLOT(i);
                p->joined[i] = p->floor[i] = p->offer_due[i] = p->offer_shift[i] = 0u;
                p->sent[i] = p->sent_at[i] = p->waiting[i] = 0u;
                p->deadline[i] = p->command[i] = p->resend[i] = 0u;
            }
        }
        fprintf(stderr, "plexusd: reclaimed route=%u name=%s\n", i, n->routes[i].name);
        plxd_remove(&n->loaded, i);
        plxd_remove(&n->exports, i);
        plxd_remove(&n->pending, i);
        n->mapped[i] = NULL;
        n->origin[i] = 0u;
        n->routes[i] = (plxd_route_t){0};
        n->samples[i] = (plxd_sample_t){0};
        n->policy[i] = (plxd_policy_t){0};
        n->retry_due[i] = n->load_due[i] = n->set_wait[i] = n->joins[i] = 0u;
        memset(&n->accepted[i], 0, sizeof(n->accepted[i]));
        n->advertise = true;
    }
}

/* UDP sleeps until the earliest timer. PMDs busy-poll a dedicated core. */
static bool plxd_network_loop(plxd_net_t *n)
{
    uint8_t buf[PLXD_MTU];
    uint64_t tick = 0, send = 0, report = 0, delay;
    struct pollfd fds[2] = {{n->link.fd, POLLIN, 0}, {plxd_sets_fd(n->sets), POLLIN, 0}};
    plxd_map_t fresh, active;
    uint64_t retry = 0u, discovery_end = plxd_us() + n->cfg.lease_us;
    eventfd_t value;
    struct timespec timeout;
    unsigned i, src;
    int len;
    bool ok = true;

    while (!atomic_load_explicit(&n->stop, memory_order_acquire)) {
        n->now = plxd_us();
        if (!n->now) {
            ok = false;
            break;
        }
        if (n->cfg.rule_count && n->load_pending) {
            plxd_load(n);
        }
        plxd_expire(n);
        for (i = 0u; i < BURST; i++) {
            len = plxd_link_recv(&n->link, &src, buf);
            if (!len) {
                break;
            }
            if (len < 0 || !plxd_dispatch(n, src, buf, (size_t)len)) {
                n->invalid++;
            } else {
                n->rx++;
            }
        }
        if (discovery_end && (n->now >= discovery_end ||
            (n->discovered | PLXD_BIT(SELF(n))) == n->cfg.nodes)) {
            plxd_sets_discovered(n->sets, n->cfg.topics);
            discovery_end = 0u;
        }
        if (n->filter_retry && n->now >= n->filter_retry) {
            plxd_retry_filters(n);
        }
        if (plxd_any(&n->pending)) {
            plxd_discover(n, discovery_end != 0u);
        }
        if (n->now >= tick) {
            if (n->cfg.reclaim_us) {
                plxd_reclaim(n);
            }
            plxd_flow_tick(&n->flow, n->now);
        }
        if (plxd_sets_changed(n->sets) || n->advertise || n->now >= tick || n->members != n->visible) {
            plxd_advertise(n);
        }
        if (n->now >= tick) {
            plxd_heartbeat(n);
            tick = n->now + n->cfg.tick_us;
        }
        if (fds[1].revents) {
            (void)eventfd_read(fds[1].fd, &value);
            fds[1].revents = 0;
        }
        fresh = plxd_sets_fresh(n->sets);
        active = plxd_sets_active(n->sets);
        if (plxd_any(&active) && (plxd_any(&fresh) || n->now >= retry)) {
            /* Give a due latest-value update a slot during a sustained
             * command burst. No idle capacity is reserved when it has none. */
            if (n->flow.pub_turn) {
                plxd_sync(n, n->flow.pub_turn);
            }
            retry = plxd_send_sets(n, active, fresh);
        }
        if (n->cfg.sync_us && n->now >= send) {
            plxd_sync(n, UINT64_MAX);
            send = n->now + n->cfg.sync_us;
        }
        if (n->now >= report || n->members != n->visible) {
            n->visible = n->members;
            plxd_report(n);
            if (!n->quiet) {
                plxd_sets_report(n->sets);
            }
            report = n->now + 1000000u;
        }
        if (fds[0].fd >= 0 && i < BURST) {
            delay = n->cfg.sync_us && send < tick ? send : tick;
            if (plxd_any(&active) && retry < delay) {
                delay = retry;
            }
            if (n->filter_retry && n->filter_retry < delay) {
                delay = n->filter_retry;
            }
            n->now = plxd_us();
            delay = delay > n->now ? delay - n->now : 0u;
            if (delay > 50000u) {
                delay = 50000u;
            }
            timeout.tv_sec = 0;
            timeout.tv_nsec = (long)delay * 1000L;
            if (ppoll(fds, 2, &timeout, NULL) < 0 && errno != EINTR) {
                ok = false;
                break;
            }
        }
    }
    plxd_report(n);
    return ok;
}

static void plxd_signal(plxd_net_t *n)
{
    int rv;
    do {
        rv = eventfd_write(n->event, 1);
    } while (rv < 0 && errno == EINTR);
}

static void *plxd_worker(void *arg)
{
    plxd_net_t *n = arg;
    unsigned i;
    bool ok = false;

    memcpy(n->routes, n->cfg.routes, sizeof(n->routes));
    n->link.fd = -1;
    n->ctx = plx_open(NULL);
    if (!n->ctx || !plxd_link_open(&n->link, &n->cfg)) {
        goto out;
    }
    n->ctx->shm.importer = true;
    EACH_ROUTE(i, &n->cfg) {
        if (n->routes[i].owner &&
            plx_topic_init(n->ctx, n->routes[i].name, 65536u) != PLX_OK) {
            fprintf(stderr, "plexusd: cannot register network topic %s\n", n->routes[i].name);
            goto out;
        }
        if (n->routes[i].owner) {
            n->mapped[i] = plx_backend_bind(n->ctx, n->routes[i].name);
            plxd_policy(n, i);
        }
    }
    if (getrandom(&n->boot, sizeof(n->boot), 0) != sizeof(n->boot) || !n->boot) {
        goto out;
    }
    plxd_flow_init(&n->flow, &n->link, n->boot, n->quiet);
    n->seq = n->boot >> 1u;
    EACH_PEER(n, i) {
        n->peers[i].challenge = ++n->seq;
    }
    if (AUTHORITY(n) || !LEADER(n)) {
        /* Slot zero replaces the authority epoch in peer mode. The pair
         * of challenges and each source boot still bind every session. */
        n->boots[0] = n->cfg.domains;
        n->boots[SELF(n)] = n->boot;
        n->members = PLXD_BIT(SELF(n));
        n->domain = n->cfg.domains;
    }
    plxd_signal(n);
    ok = plxd_network_loop(n);
out:
    if (!ok) {
        atomic_store(&n->failed, true);
        plxd_signal(n);
    }
    plx_close(n->ctx);
    plxd_link_close(&n->link);
    return NULL;
}

static bool plxd_start_worker(plxd_net_t *n)
{
    plxd_sets_configure(n->sets, (uint32_t)(n->cfg.lease_us / 1000u));
    return pthread_create(&n->thread, NULL, plxd_worker, n) == 0;
}

plxd_net_t *plxd_net_start(const char *file, plxd_sets_t *sets, bool quiet)
{
    plxd_net_t *n = calloc(1u, sizeof(*n));

    if (n != NULL) {
        n->sets = sets;
        n->quiet = quiet;
        atomic_init(&n->stop, false);
        atomic_init(&n->load_pending, false);
        for (unsigned i = 0u; i < PLXD_PAGES; i++) {
            atomic_init(&n->published[i], 0u);
        }
        for (unsigned i = 0u; i <= PLXD_ROUTES; i++) {
            atomic_init(&n->idle[i], 0u);
        }
        atomic_init(&n->failed, false);
        n->event = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
        if (n->event < 0 || !plxd_parse_config(&n->cfg, file) ||
            !plxd_start_worker(n)) {
            if (n->event >= 0) {
                (void)close(n->event);
            }
            free(n);
            n = NULL;
        }
    }
    return n;
}

/* Count includes one directory reference and the network mapping. These
 * hooks run on the control thread, including the final eligibility check. */
void plxd_net_refs(plxd_net_t *n, int route, size_t count)
{
    unsigned i = (unsigned)abs(route);
    if (n && n->cfg.reclaim_us && i && !plxd_has(&n->cfg.topics, i)) {
        atomic_store(&n->idle[i], count == 2u ? plxd_us() : 0u);
    }
}

bool plxd_net_release(plxd_net_t *n, int route, unsigned index, uint64_t idle)
{
    unsigned i = (unsigned)abs(route);

    if (!n || !n->cfg.reclaim_us || !i || !idle || idle != atomic_load(&n->idle[i]) ||
        !(atomic_load(&n->published[PAGE(i)]) & SLOT(i)) ||
        !plxd_sets_unbind(n->sets, i, index)) {
        return false;
    }
    atomic_store(&n->idle[i], 0u);
    (void)atomic_fetch_and(&n->published[PAGE(i)], ~SLOT(i));
    return true;
}

/* Only the control thread allocates IDs. Static names take precedence.
 * A dynamic name with two possible owners is rejected on every node. */
int plxd_net_plan(const plxd_net_t *n, const char *name, int *route, unsigned *owner)
{
    unsigned i, available = 0u;
    if (!n) {
        return PLX_OK;
    }
    EACH_ROUTE(i, &n->cfg) {
        bool used = atomic_load(&n->published[PAGE(i)]) & SLOT(i);
        const plxd_route_t *r = used ? &n->directory[i] : &n->cfg.routes[i];
        if (r->owner && !strcmp(r->name, name)) {
            *route = r->owner == SELF(n) ? (int)i : -(int)i;
            return PLX_OK;
        }
        if (!r->owner && !available) {
            available = i;
        }
    }
    if (!plxd_owner(&n->cfg, name, owner)) {
        return PLX_ERR_INVAL;
    }
    if (*owner) {
        if (!available) {
            return PLX_ERR_LIMIT;
        }
        *route = *owner == SELF(n) ? (int)available : -(int)available;
    }
    return PLX_OK;
}

void plxd_net_register(plxd_net_t *n, const char *name, int route, unsigned owner)
{
    unsigned i = (unsigned)abs(route);
    n->directory[i].owner = owner;
    memcpy(n->directory[i].name, name, strlen(name) + 1u);
    (void)atomic_fetch_or(&n->published[PAGE(i)], SLOT(i));
    atomic_store(&n->load_pending, true);
    (void)eventfd_write(plxd_sets_fd(n->sets), 1u);
}

int plxd_net_fd(const plxd_net_t *net)
{
    return net ? net->event : -1;
}

bool plxd_net_ready(plxd_net_t *net)
{
    eventfd_t value;
    int rv;
    do {
        rv = eventfd_read(net->event, &value);
    } while (rv < 0 && errno == EINTR);
    return rv == 0 && !atomic_load(&net->failed);
}

void plxd_net_stop(plxd_net_t *net)
{
    if (net != NULL) {
        atomic_store(&net->stop, true);
        (void)eventfd_write(plxd_sets_fd(net->sets), 1u);
        (void)pthread_join(net->thread, NULL);
        (void)close(net->event);
        free(net);
    }
}
