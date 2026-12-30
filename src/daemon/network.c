/* 2026-12-30 | v0.7 | static mesh, leased admission, exact filters and
 * optional latest-value replication. One thread owns all mutable peer state. */
#define _GNU_SOURCE
#include "lib/internal.h"
#include "link.h"
#include "network.h"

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

#define HEADER 52u
#define ITEM 20u
#define MAX_SAMPLE (PLXD_MTU - HEADER - 8u - ITEM)
#define GRANT_BYTES (16u + PLXD_IDS * 8u)
#define BURST 64u
#define SELF(n) ((n)->cfg.local)
#define LEADER(n) ((n)->cfg.leader)
#define AUTHORITY(n) (SELF(n) == LEADER(n))
#define EACH_PEER(n,i) PLXD_EACH(i) if ((i) != SELF(n) && ((n)->cfg.nodes & PLXD_BIT(i)))

enum plxd_type { HELLO = 1, WELCOME, ADMIT, GRANT, FILTER, EXT = 17, SET, SET_ACK };

typedef struct plxd_peer_s {
    uint64_t challenge, remote, boot;
    unsigned next_id;
    uint64_t hello, echo, last_seen, last_request, request, reply, granted;
    uint64_t filter_seq, filter_time, filter, data_seq;
    uint64_t sent[PLXD_IDS + 1u], sent_at[PLXD_IDS + 1u];
} plxd_peer_t;

typedef struct plxd_sample_s {
    uint64_t boot, version, applied, age_ns, confirmed;
} plxd_sample_t;

struct plxd_net_s {
    plxd_config_t cfg;
    plxd_sets_t *sets;
    struct {
        uint64_t boot, id;
        int status;
    } accepted[PLXD_IDS + 1u];
    pthread_t thread;
    _Atomic bool stop, failed;
    int event;
    plxd_link_t link;
    plx_ctx_t *ctx;
    plxd_peer_t peers[PLXD_IDS + 1u];
    plxd_sample_t samples[PLXD_IDS + 1u];
    uint64_t boot, seq, now, domain, members, local_filter, visible;
    uint64_t boots[PLXD_IDS + 1u];
    uint64_t tx, rx, invalid, errors, expired, denied, drops, duplicates;
    uint64_t packets, bytes, items, skipped, applied, oversize;
};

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

/* Explicit little-endian wire values; no C padding or unaligned loads. */
static void put(uint8_t *p, uint64_t v, unsigned bytes)
{
    unsigned i;
    for (i = 0u; i < bytes; i++) {
        p[i] = (uint8_t)(v >> (8u * i));
    }
}

static uint64_t get(const uint8_t *p, unsigned bytes)
{
    uint64_t v = 0u;
    unsigned i;
    for (i = 0u; i < bytes; i++) {
        v |= (uint64_t)p[i] << (8u * i);
    }
    return v;
}

static bool plxd_send(plxd_net_t *n, unsigned id, uint8_t type, uint64_t dest,
                      uint64_t seq, uint8_t *p, size_t body)
{
    bool sent;
    memcpy(p, "PLX1", 4u);
    p[4] = 1u;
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
    sent = plxd_link_send(&n->link, id, p, HEADER + body);
    if (sent) {
        n->tx++;
    } else {
        n->errors++;
    }
    return sent;
}

static void plxd_clear_filter(plxd_net_t *n, unsigned id, bool offline)
{
    plxd_peer_t *p = &n->peers[id];

    /* Missing periodic FILTER alone must not silently shrink SET fanout. */
    if (offline) {
        plxd_sets_filter(n->sets, id, 0u, true);
    }
    p->filter = 0u;
    p->filter_time = 0u;
    memset(p->sent, 0, sizeof(p->sent));
}

static bool plxd_allowed(const plxd_net_t *n, unsigned id)
{
    const plxd_peer_t *p = &n->peers[id];
    return n->domain && p->last_seen && (n->members & PLXD_BIT(id)) && n->boots[id] == p->boot;
}

/* A follower loses the whole admission view on leader timeout. Peer-to-peer
 * traffic and filter updates can never prolong an authority lease. */
static void plxd_revoke(plxd_net_t *n, unsigned id)
{
    unsigned i;
    n->peers[id].granted = 0u;
    if (AUTHORITY(n)) {
        n->members &= ~PLXD_BIT(id);
        n->boots[id] = 0u;
    } else if (id == LEADER(n)) {
        n->members = 0u;
        n->domain = 0u;
        memset(n->boots, 0, sizeof(n->boots));
        EACH_PEER(n, i) {
            plxd_clear_filter(n, i, true);
        }
    }
    plxd_clear_filter(n, id, true);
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
            memset(p, 0, sizeof(*p));
            p->challenge = ++n->seq;
        } else if (p->granted && n->now - p->granted >= lease) {
            n->expired++;
            plxd_revoke(n, i);
        } else if (p->filter_time && n->now - p->filter_time >= lease) {
            plxd_clear_filter(n, i, false);
        }
    }
}

static void plxd_heartbeat(plxd_net_t *n)
{
    unsigned i;
    uint8_t buf[PLXD_MTU];
    plxd_peer_t *p;
    const plxd_route_t *r;

    n->local_filter = 0;
    PLXD_EACH(i) {
        r = &n->cfg.routes[i];
        if (r->owner && r->owner != SELF(n) && plx_backend_interested(n->ctx, r->name)) {
            n->local_filter |= PLXD_BIT(i);
        }
    }
    EACH_PEER(n, i) {
        p = &n->peers[i];
        p->hello = ++n->seq;
        buf[HEADER] = 1u;
        buf[HEADER + 1u] = 1u;
        (void)plxd_send(n, i, HELLO, 0, p->hello, buf, 2u);
        if (!p->last_seen) {
            continue;
        }
        if (i == LEADER(n)) {
            p->request = ++n->seq;
            put(buf + HEADER, n->cfg.domains, 8u);
            (void)plxd_send(n, i, ADMIT, p->remote, p->request, buf, 8u);
        }
        if (plxd_allowed(n, i)) {
            put(buf + HEADER, n->boots[LEADER(n)], 8u);
            put(buf + HEADER + 8u, n->local_filter, 8u);
            (void)plxd_send(n, i, FILTER, p->remote, ++n->seq, buf, 16u);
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
            plxd_clear_filter(n, i, true);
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
    plxd_revoke(n, LEADER(n));
out:
    return ok;
}

/* Validate all item boundaries and owners before applying any item. */
static bool plxd_receive_samples(plxd_net_t *n, unsigned id, const uint8_t *b, size_t len)
{
    size_t off, size;
    unsigned topic;
    uint64_t ver, seen = 0u;
    plxd_sample_t *sample;
    const plxd_route_t *route;
    plxd_peer_t *peer = &n->peers[id];
    bool ok = false;

    if (!n->cfg.sync_us || !len) {
        goto out;
    }
    for (off = 0; off < len; off += ITEM + size) {
        if (len - off < ITEM) {
            goto out;
        }
        topic = b[off];
        size = get(b + off + 2, 2u);
        if (!topic || topic > PLXD_IDS || n->cfg.routes[topic].owner != id ||
            (seen & PLXD_BIT(topic)) || b[off + 1] || !get(b + off + 4, 8u) || size > len - off - ITEM) {
            goto out;
        }
        seen |= PLXD_BIT(topic);
    }
    for (off = 0; off < len; off += ITEM + size) {
        topic = b[off];
        size = get(b + off + 2, 2u);
        route = &n->cfg.routes[topic];
        if (!plx_backend_interested(n->ctx, route->name)) {
            continue;
        }
        sample = &n->samples[topic];
        ver = get(b + off + 4, 8u);
        if (sample->boot == peer->boot && ver <= sample->version) {
            n->duplicates++;
            if (ver == sample->version) {
                sample->confirmed = n->now;
            }
            continue;
        }
        n->ctx->shm.age_ns = get(b + off + 12, 8u);
        n->ctx->shm.source_version = ver;
        if (plx_pub(n->ctx, route->name, b + off + ITEM, size) != PLX_OK) {
            n->drops++;
            continue;
        }
        sample->version = ver;
        sample->boot = peer->boot;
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
#define SET_PREFIX 12u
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
        get(body + 10u, 2u) != len - SET_PREFIX) {
        goto out;
    }
    route = body[8];
    if (!route || route > PLXD_IDS) {
        goto out;
    }
    owner = n->cfg.routes[route].owner;
    if (type == SET_ACK && owner == SELF(n) && len == SET_PREFIX) {
        status = -(int)body[9];
        if (status == PLX_OK || status == PLX_ERR_BUSY || status == PLX_ERR_NOTFOUND ||
            status == PLX_ERR_NOMEM) {
            plxd_sets_ack(n->sets, route, peer, id, status);
            ok = true;
        }
    } else if (type == SET && owner == peer && !body[9]) {
        if (n->accepted[route].boot != n->peers[peer].boot || id > n->accepted[route].id) {
            status = plxd_sets_take(n->sets, route, body + SET_PREFIX, len - SET_PREFIX);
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

/* SET bypasses EXT sampling and supersession. Repeat only unacknowledged targets. */
static void plxd_send_sets(plxd_net_t *n, uint64_t active)
{
    uint8_t buf[PLXD_MTU];
    plxd_set_tx_t tx;
    unsigned route, peer;

    PLXD_EACH(route) {
        if (!(active & PLXD_BIT(route)) || !plxd_sets_send(n->sets, route, &tx)) {
            continue;
        }
        put(buf + HEADER, n->boots[LEADER(n)], 8u);
        buf[HEADER + 8u] = (uint8_t)route;
        buf[HEADER + 9u] = 0u;
        put(buf + HEADER + 10u, tx.len, 2u);
        memcpy(buf + HEADER + SET_PREFIX, tx.data, tx.len);
        EACH_PEER(n, peer) {
            if ((tx.targets & PLXD_BIT(peer)) && plxd_allowed(n, peer)) {
                (void)plxd_send(n, peer, SET, n->peers[peer].remote, tx.id, buf, SET_PREFIX + tx.len);
            }
        }
    }
}

static bool plxd_dispatch(plxd_net_t *n, unsigned id, uint8_t *buf, size_t size)
{
    plxd_peer_t *p = &n->peers[id];
    uint8_t *b = buf + HEADER;
    uint64_t sender, dest, seq, boot, filter;
    unsigned i, type;
    size_t len;
    bool ok = false;

    if (size < HEADER || memcmp(buf, "PLX1", 4u) || buf[4] != 1u || get(buf + 6, 2u) ||
        get(buf + 8, 2u) != size - HEADER || buf[10] != id || buf[11] != SELF(n) ||
        get(buf + 12, 8u) != n->cfg.catalog) {
        goto out;
    }
    type = buf[5];
    sender = get(buf + 20, 8u);
    dest = get(buf + 28, 8u);
    seq = get(buf + 36, 8u);
    boot = get(buf + 44, 8u);
    len = size - HEADER;
    if (!sender || !seq || !boot) {
        goto out;
    }
    if (type == HELLO && !dest && len == 2u && b[0] == 1u && b[1] >= 1u) {
        b[0] = 1u;
        ok = plxd_send(n, id, WELCOME, sender, seq, buf, 1u);
        goto out;
    }
    if (dest != p->challenge) {
        goto out;
    }
    if (type == WELCOME && len == 1u && b[0] == 1u && seq == p->hello && seq > p->echo) {
        if (p->remote != sender || p->boot != boot) {
            plxd_revoke(n, id);
            p->last_request = p->reply = p->request = p->filter_seq = p->data_seq = 0u;
            p->remote = sender;
            p->boot = boot;
            fprintf(stderr, "plexusd: peer=%u link=up boot=%" PRIx64 "\n", id, boot);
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
        if (type == FILTER && len == 16u && seq > p->filter_seq) {
            filter = get(b + 8u, 8u);
            if (filter & ~n->cfg.topics) {
                goto out;
            }
            PLXD_EACH(i) {
                if ((filter ^ p->filter) & PLXD_BIT(i)) {
                    p->sent[i] = 0u;
                }
            }
            p->filter_seq = seq;
            if (!p->filter_time || p->filter != filter) {
                plxd_sets_filter(n->sets, id, filter, false);
            }
            p->filter_time = n->now;
            p->filter = filter;
            ok = true;
        } else if (type == SET || type == SET_ACK) {
            ok = plxd_receive_set(n, id, type, seq, buf, len);
        } else if (type == EXT && seq > p->data_seq) {
            ok = plxd_receive_samples(n, id, b + 8u, len - 8u);
            if (ok) {
                p->data_seq = seq;
            }
        }
    }
out:
    return ok;
}

/* Commit send cursors only when the transport takes ownership. */
static void plxd_flush(plxd_net_t *n, unsigned id, uint8_t *buf, size_t used)
{
    size_t off;
    unsigned topic;
    plxd_peer_t *p = &n->peers[id];
    uint64_t ver;

    if (plxd_send(n, id, EXT, p->remote, ++n->seq, buf, used - HEADER)) {
        n->packets++;
        n->bytes += used;
        for (off = HEADER + 8u; off < used; off += ITEM + get(buf + off + 2, 2u)) {
            topic = buf[off];
            ver = get(buf + off + 4, 8u);
            if (p->sent[topic] && ver > p->sent[topic]) {
                n->skipped += ver - p->sent[topic] - 1u;
            }
            p->sent[topic] = ver;
            p->sent_at[topic] = n->now;
            n->items++;
        }
    }
}

/* No pending FIFO. Re-sample at each tick, including after backpressure.
 * One packet per peer per tick; rotate the starting topic after a full frame. */
static void plxd_sync(plxd_net_t *n)
{
    unsigned i, j, k;
    size_t used;
    uint8_t buf[PLXD_MTU], data[MAX_SAMPLE];
    plxd_peer_t *p;
    plx_snapshot_t snap;
    const plxd_route_t *r;
    int rv;

    EACH_PEER(n, i) {
        p = &n->peers[i];
        if (!plxd_allowed(n, i) || !p->filter) {
            continue;
        }
        put(buf + HEADER, n->boots[LEADER(n)], 8u);
        used = HEADER + 8u;
        for (k = 0u; k < PLXD_IDS; k++) {
            j = (p->next_id + k) % PLXD_IDS + 1u;
            r = &n->cfg.routes[j];
            if (r->owner != SELF(n) || !(p->filter & PLXD_BIT(j))) {
                continue;
            }
            rv = plx_snapshot(n->ctx, r->name, data, sizeof(data), &snap);
            if (rv == PLX_ERR_LIMIT) {
                n->oversize++;
                continue;
            }
            if (rv != PLX_OK || (snap.version == p->sent[j] && n->now - p->sent_at[j] < n->cfg.refresh_us)) {
                continue;
            }
            if (used + ITEM + snap.len > sizeof(buf)) {
                p->next_id = j - 1u;
                break;
            }
            buf[used] = j;
            buf[used + 1] = 0;
            put(buf + used + 2, snap.len, 2u);
            put(buf + used + 4, snap.version, 8u);
            put(buf + used + 12, snap.age_ns, 8u);
            memcpy(buf + used + ITEM, data, snap.len);
            used += ITEM + snap.len;
        }
        if (used > HEADER + 8u) {
            plxd_flush(n, i, buf, used);
        }
    }
}

static void plxd_report(plxd_net_t *n)
{
    unsigned i;
    plxd_peer_t *p;
    plxd_sample_t *sample;

    fprintf(stderr, "plexusd: net node=%u domain=%" PRIx64 " members=%" PRIx64
            " interest=%" PRIx64 " tx=%" PRIu64 " rx=%" PRIu64 " invalid=%" PRIu64
            " denied=%" PRIu64 " expired=%" PRIu64 " errors=%" PRIu64 " drops=%" PRIu64
            " packets=%" PRIu64 " bytes=%" PRIu64 " items=%" PRIu64 " skipped=%" PRIu64
            " applied=%" PRIu64 " duplicate=%" PRIu64 " oversize=%" PRIu64 "\n",
            SELF(n), n->domain, n->members, n->local_filter, n->tx, n->rx, n->invalid,
            n->denied, n->expired, n->errors, n->drops, n->packets, n->bytes, n->items,
            n->skipped, n->applied, n->duplicates, n->oversize);
    EACH_PEER(n, i) {
        p = &n->peers[i];
        fprintf(stderr, "plexusd: peer=%u up=%u allowed=%u filter=%" PRIx64 " echo_age_us=%" PRIu64 "\n",
                i, !!p->last_seen, plxd_allowed(n, i), p->filter, p->last_seen ? n->now - p->last_seen : 0u);
    }
    PLXD_EACH(i) {
        sample = &n->samples[i];
        if (sample->applied) {
            fprintf(stderr, "plexusd: topic=%s source_version=%" PRIu64
                    " age_us=%" PRIu64 " confirmed_us=%" PRIu64 "\n", n->cfg.routes[i].name,
                    sample->version, sample->age_ns / 1000u + n->now - sample->applied,
                    n->now - sample->confirmed);
        }
    }
}

/* UDP sleeps until the earliest timer. PMDs busy-poll a dedicated core. */
static bool plxd_network_loop(plxd_net_t *n)
{
    uint8_t buf[PLXD_MTU];
    uint64_t tick = 0, send = 0, report = 0, delay;
    struct pollfd fds[2] = {{n->link.fd, POLLIN, 0}, {plxd_sets_fd(n->sets), POLLIN, 0}};
    uint64_t retry = 0u, fresh;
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
        if (n->now >= tick) {
            plxd_heartbeat(n);
            tick = n->now + n->cfg.tick_us;
        }
        if (fds[1].revents) {
            (void)eventfd_read(fds[1].fd, &value);
            fds[1].revents = 0;
        }
        fresh = plxd_sets_fresh(n->sets);
        if (plxd_sets_active(n->sets)) {
            if (n->now >= retry) {
                plxd_send_sets(n, plxd_sets_active(n->sets));
                retry = n->now + SET_RETRY_US;
            } else if (fresh) {
                plxd_send_sets(n, fresh);
            }
        }
        if (n->cfg.sync_us && n->now >= send) {
            plxd_sync(n);
            send = n->now + n->cfg.sync_us;
        }
        if (n->now >= report || n->members != n->visible) {
            n->visible = n->members;
            plxd_report(n);
            plxd_sets_report(n->sets);
            report = n->now + 1000000u;
        }
        if (fds[0].fd >= 0 && i < BURST) {
            delay = n->cfg.sync_us && send < tick ? send : tick;
            if (plxd_sets_active(n->sets) && retry < delay) {
                delay = retry;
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

    n->link.fd = -1;
    n->ctx = plx_open(NULL);
    if (!n->ctx || !plxd_link_open(&n->link, &n->cfg)) {
        goto out;
    }
    n->ctx->shm.importer = true;
    PLXD_EACH(i) {
        if (n->cfg.routes[i].owner &&
            plx_topic_init(n->ctx, n->cfg.routes[i].name, 65536u) != PLX_OK) {
            fprintf(stderr, "plexusd: cannot register network topic %s\n", n->cfg.routes[i].name);
            goto out;
        }
    }
    if (getrandom(&n->boot, sizeof(n->boot), 0) != sizeof(n->boot) || !n->boot) {
        goto out;
    }
    n->seq = n->boot >> 1u;
    EACH_PEER(n, i) {
        n->peers[i].challenge = ++n->seq;
    }
    if (AUTHORITY(n)) {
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

plxd_net_t *plxd_net_start(const char *file, plxd_sets_t *sets)
{
    plxd_net_t *n = calloc(1u, sizeof(*n));

    if (n != NULL) {
        n->sets = sets;
        atomic_init(&n->stop, false);
        atomic_init(&n->failed, false);
        n->event = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
        if (n->event < 0 || !plxd_parse_config(&n->cfg, file) ||
            pthread_create(&n->thread, NULL, plxd_worker, n) != 0) {
            if (n->event >= 0) {
                (void)close(n->event);
            }
            free(n);
            n = NULL;
        }
    }
    return n;
}

int plxd_net_route(const plxd_net_t *net, const char *topic)
{
    unsigned i;
    int role = 0;

    if (net != NULL) {
        PLXD_EACH(i) {
            if (!strcmp(net->cfg.routes[i].name, topic)) {
                role = net->cfg.routes[i].owner == SELF(net) ? (int)i : -(int)i;
                break;
            }
        }
    }
    return role;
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
        (void)pthread_join(net->thread, NULL);
        (void)close(net->event);
        free(net);
    }
}
