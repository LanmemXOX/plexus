/* Subscription-driven peer routing. Only the daemon control thread appends
 * sources. The network worker owns every binding, cursor and retry timer. */
#include "net_private.h"

#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/eventfd.h>

#define BODY (PLXD_MTU - HEADER - 8u)
#define RETRY_US 20000u
#define SAMPLE_HEADER 22u
#define MAX_PATTERNS (PLX_MAX_SUBSCRIPTIONS * PLX_SHM_MAX_CONNECTIONS)

typedef struct source_s {
    char name[PLX_MAX_TOPIC + 1u];
    unsigned route, size;
    plx_shm_topic_t *mapped;
    struct edge_s *targets;
} source_t;

typedef struct edge_s {
    struct edge_s *next;
    source_t *source;
    plxd_target_t target;
    uint64_t serial, floor, retry, sent, refreshed;
    uint64_t command, deadline, resend;
} edge_t;

typedef struct mirror_s {
    plx_shm_topic_t *mapped;
    unsigned route, size;
    uint64_t boot, version, command, serial;
    int status;
} mirror_t;

typedef struct session_s {
    plxd_pattern_t *patterns, *staging;
    unsigned count, receiving, total, scanned;
    uint64_t revision, incoming, acknowledged, retry;
    unsigned offset, listed;
    edge_t **edges;
    unsigned used, capacity, cursor, offer;
    mirror_t **pages[256];
} session_t;

typedef struct plxd_demand_s {
    source_t *sources;
    _Atomic(source_t *) by_route[PLXD_META_COUNT + 1u];
    mirror_t *mirrors[PLXD_META_COUNT + 1u];
    _Atomic unsigned published, imported;
    session_t peers[PLXD_IDS + 1u];
    plxd_pattern_t *patterns;
    unsigned count, cursor;
    uint64_t owners, revision, rejected, targets, controls;
} demand_t;

bool plxd_demand_open(plxd_net_t *n)
{
    demand_t *d = calloc(1u, sizeof(*d));
    if (!d) {
        return false;
    }
    if (n->cfg.export_limit) {
        d->sources = calloc(n->cfg.export_limit, sizeof(*d->sources));
        if (!d->sources) {
            free(d);
            return false;
        }
    }
    for (unsigned i = 0; i < n->cfg.rule_count; ++i) {
        d->owners |= PLXD_BIT(n->cfg.rules[i].owner);
    }
    atomic_init(&d->published, 0u);
    atomic_init(&d->imported, 0u);
    for (unsigned i = 0u; i <= PLXD_META_COUNT; ++i) {
        atomic_init(&d->by_route[i], NULL);
    }
    n->demand = d;
    plxd_sets_demand(n->sets);
    return true;
}

static void remove_edge(plxd_net_t *n, edge_t *edge)
{
    edge_t **link = &edge->source->targets;
    while (*link != edge) {
        link = &(*link)->next;
    }
    *link = edge->next;
    if (edge->target.revision) {
        plxd_sets_target(n->sets, edge->source->route, &edge->target, 0u);
        n->demand->targets--;
    }
    free(edge);
}

void plxd_demand_clear(plxd_net_t *n, unsigned id)
{
    session_t *p = &n->demand->peers[id];
    for (unsigned i = 0; i < p->used; ++i) {
        remove_edge(n, p->edges[i]);
    }
    for (unsigned i = 0; i < 256u; ++i) {
        free(p->pages[i]);
    }
    free(p->patterns);
    free(p->staging);
    free(p->edges);
    memset(p, 0, sizeof(*p));
}

void plxd_demand_close(plxd_net_t *n)
{
    demand_t *d = n->demand;
    if (d) {
        unsigned id;
        PLXD_EACH(id) {
            plxd_demand_clear(n, id);
        }
        for (unsigned i = 1u; i <= PLXD_META_COUNT; ++i) {
            free(d->mirrors[i]);
        }
        free(d->sources);
        free(d->patterns);
        free(d);
    }
}

int plxd_demand_plan(const plxd_net_t *n, const char *name, int *route, unsigned *owner,
                     unsigned index, uint64_t size)
{
    if (!plxd_owner(&n->cfg, name, owner)) {
        return PLX_ERR_INVAL;
    }
    if (!*owner) {
        return PLX_OK;
    }
    if (size != 65536u && !plx_small(size)) {
        return PLX_ERR_INVAL;
    }
    bool local = *owner == SELF(n);
    if (local ? n->demand->published >= n->cfg.export_limit :
                n->demand->imported >= n->cfg.import_limit) {
        return PLX_ERR_LIMIT;
    }
    *route = local ? (int)(index + 1u) : -(int)(index + 1u);
    return PLX_OK;
}

void plxd_demand_register(plxd_net_t *n, const char *name, int route, uint64_t size)
{
    demand_t *d = n->demand;
    if (route < 0) {
        d->imported++;
    } else {
        unsigned i = atomic_load(&d->published);
        source_t *src = &d->sources[i];
        src->size = (unsigned)size;
        src->route = (unsigned)route;
        strcpy(src->name, name);
        d->by_route[route] = src;
        atomic_store(&d->published, i + 1u);
        (void)eventfd_write(plxd_sets_fd(n->sets), 1u);
    }
}

static bool send_frame(plxd_net_t *n, unsigned id, uint8_t type, uint64_t seq,
                       uint8_t *frame, size_t len)
{
    put(frame + HEADER, n->boots[0], 8u);
    if (type != SAMPLE && type != COMMAND) {
        n->demand->controls++;
    }
    return plxd_send(n, id, type, n->peers[id].remote, seq, frame, len + 8u);
}

static uint64_t match_serial(const plxd_pattern_t *list, unsigned count, const char *name)
{
    uint64_t serial = 0;
    for (unsigned i = 0; i < count; ++i) {
        if (list[i].serial > serial && plxd_matches(list[i].name, name)) {
            serial = list[i].serial;
        }
    }
    return serial;
}

static edge_t *find_edge(plxd_net_t *n, unsigned route, unsigned peer)
{
    demand_t *d = n->demand;
    if (!route || route > PLXD_META_COUNT || !atomic_load(&d->published) || !d->by_route[route]) {
        return NULL;
    }
    for (edge_t *e = d->by_route[route]->targets; e; e = e->next) {
        if (e->target.peer == peer) {
            return e;
        }
    }
    return NULL;
}

static plx_shm_topic_t *map_topic(plxd_net_t *n, const char *name, unsigned size)
{
    return plx_backend_topic_init(n->ctx, name, size) == PLX_OK ? plx_backend_bind(n->ctx, name) : NULL;
}

/* Recompute only on a registration change. Directory growth resumes at
 * the first unseen source. Stable edge addresses are shared with SET. */
static void reconcile(plxd_net_t *n, unsigned id)
{
    demand_t *d = n->demand;
    session_t *p = &d->peers[id];
    unsigned end = atomic_load(&d->published);
    if (!p->count) {
        return;
    }
    unsigned budget = 128u;
    while (p->scanned < end && budget--) {
        source_t *src = &d->sources[p->scanned];
        uint64_t serial = match_serial(p->patterns, p->count, src->name);
        if (serial) {
            edge_t *e = find_edge(n, src->route, id);
            if (!src->mapped) {
                src->mapped = map_topic(n, src->name, src->size);
                if (!src->mapped) {
                    break;
                }
            }
            if (!e) {
                if (p->used == p->capacity) {
                    unsigned cap = p->capacity ? 2u * p->capacity : 16u;
                    edge_t **v = realloc(p->edges, cap * sizeof(*v));
                    if (!v) {
                        break;
                    }
                    p->edges = v;
                    p->capacity = cap;
                }
                e = calloc(1u, sizeof(*e));
                if (!e) {
                    break;
                }
                e->source = src;
                e->target.peer = id;
                e->next = src->targets;
                src->targets = e;
                p->edges[p->used++] = e;
            }
            if (e->serial != serial) {
                e->serial = serial;
                e->floor = plx_backend_committed(src->mapped);
                e->retry = 0;
            }
        }
        ++p->scanned;
    }
}

static void send_interest(plxd_net_t *n, unsigned id)
{
    demand_t *d = n->demand;
    session_t *p = &d->peers[id];
    uint8_t frame[PLXD_MTU], *b = frame + HEADER + 8u;
    size_t off = 4;
    if (!(d->owners & PLXD_BIT(id)) || !d->revision || p->acknowledged == d->revision ||
        p->retry > n->now || (!d->count && !p->listed)) {
        return;
    }
    put(b, d->count, 2u);
    put(b + 2, p->offset, 2u);
    for (unsigned i = p->offset; i < d->count; ++i) {
        size_t len = strlen(d->patterns[i].name);
        if (off + 9u + len > BODY) {
            break;
        }
        put(b + off, d->patterns[i].serial, 8u);
        b[off + 8] = (uint8_t)len;
        memcpy(b + off + 9, d->patterns[i].name, len);
        off += 9u + len;
    }
    p->listed = 1u;
    send_frame(n, id, INTEREST, d->revision, frame, off);
    p->retry = n->now + RETRY_US;
}

static bool receive_interest(plxd_net_t *n, unsigned id, uint64_t seq, const uint8_t *b, size_t len)
{
    session_t *p = &n->demand->peers[id];
    uint8_t frame[PLXD_MTU];
    if (len < 4u || seq < p->revision || seq < p->incoming) {
        return false;
    }
    unsigned total = (unsigned)get(b, 2u), start = (unsigned)get(b + 2, 2u);
    if (total > MAX_PATTERNS || start > total) {
        return false;
    }
    if (seq > p->incoming) {
        if (start) {
            return false;
        }
        plxd_pattern_t *list = calloc(total ? total : 1u, sizeof(*list));
        if (!list) {
            return false;
        }
        free(p->staging);
        p->staging = list;
        p->incoming = seq;
        p->total = total;
        p->receiving = 0u;
    }
    if (p->total != total || start > p->receiving) {
        return false;
    }
    if (start == p->receiving && p->revision < seq) {
        unsigned count = start;
        for (size_t off = 4; off < len;) {
            if (count >= total || len - off < 9u) {
                return false;
            }
            plxd_pattern_t *v = &p->staging[count++];
            size_t bytes = b[off + 8];
            v->serial = get(b + off, 8u);
            off += 9;
            if (!v->serial || v->serial > seq || !bytes || bytes > PLX_MAX_TOPIC ||
                bytes > len - off || memchr(b + off, 0, bytes)) {
                return false;
            }
            memcpy(v->name, b + off, bytes);
            v->name[bytes] = 0;
            off += bytes;
        }
        p->receiving = count;
        if (count == total) {
            free(p->patterns);
            p->patterns = p->staging;
            p->staging = NULL;
            p->count = total;
            p->revision = seq;
            p->scanned = 0u;
            for (unsigned i = 0u; i < p->used;) {
                if (match_serial(p->patterns, total, p->edges[i]->source->name)) {
                    ++i;
                } else {
                    remove_edge(n, p->edges[i]);
                    p->edges[i] = p->edges[--p->used];
                }
            }
        }
    }
    put(frame + HEADER + 8, p->receiving, 2u);
    return send_frame(n, id, INTEREST_ACK, seq, frame, 2u);
}

/* Route numbers belong to a single source boot. Lookup never depends on
 * the numeric ID or allocation order used on the receiving machine. */
static mirror_t *lookup(session_t *p, unsigned wire)
{
    if (!wire || wire > PLXD_META_COUNT) {
        return NULL;
    }
    --wire;
    return p->pages[wire / 256u] ? p->pages[wire / 256u][wire % 256u] : NULL;
}

static int install(plxd_net_t *n, unsigned peer, unsigned wire, uint64_t serial,
                   unsigned size, uint64_t floor, const char *name)
{
    demand_t *d = n->demand;
    session_t *p = &d->peers[peer];
    unsigned owner = 0;
    if (!wire || wire > PLXD_META_COUNT || (size != 65536u && !plx_small(size)) ||
        !plx_internal_valid_topic(name, NULL) || !plxd_owner(&n->cfg, name, &owner) ||
        owner != peer || !plxd_sets_wanted(n->sets, name, serial)) {
        return PLX_ERR_NOTFOUND;
    }
    plx_shm_topic_t *mapped = map_topic(n, name, size);
    if (!mapped) {
        return PLX_ERR_LIMIT;
    }
    unsigned route = plx_backend_index(n->ctx, mapped) + 1u;
    unsigned page = (wire - 1u) / 256u;
    if (!p->pages[page]) {
        p->pages[page] = calloc(256u, sizeof(mirror_t *));
        if (!p->pages[page]) {
            return PLX_ERR_NOMEM;
        }
    }
    mirror_t *m = d->mirrors[route];
    mirror_t *old = lookup(p, wire);
    if (old && old != m) {
        return PLX_ERR_INVAL;
    }
    if (!m) {
        m = calloc(1u, sizeof(*m));
        if (!m) {
            return PLX_ERR_NOMEM;
        }
        d->mirrors[route] = m;
    }
    if (m->boot != n->boots[peer]) {
        *m = (mirror_t){.boot = n->boots[peer], .mapped = mapped, .route = route, .size = size};
    }
    p->pages[page][(wire - 1u) % 256u] = m;
    m->serial = serial;
    plxd_sets_confirm(n->sets, route, serial, m->boot, floor);
    return PLX_OK;
}

static void send_bindings(plxd_net_t *n, unsigned id)
{
    session_t *p = &n->demand->peers[id];
    uint8_t frame[PLXD_MTU], *b = frame + HEADER + 8u;
    unsigned budget = 32u;
    for (unsigned i = 0; i < p->used && budget; ++i) {
        p->offer %= p->used;
        edge_t *e = p->edges[p->offer++];
        if (e->target.revision == e->serial || n->now < e->retry) {
            continue;
        }
        size_t len = strlen(e->source->name);
        put(b, e->source->route, 4u);
        put(b + 4, e->source->size, 4u);
        put(b + 8, e->floor, 8u);
        memcpy(b + 16, e->source->name, len);
        send_frame(n, id, BIND, e->serial, frame, 16u + len);
        e->retry = n->now + 5u * RETRY_US;
        --budget;
    }
}

static bool receive_binding(plxd_net_t *n, unsigned id, uint64_t serial, const uint8_t *b, size_t len)
{
    char name[PLX_MAX_TOPIC + 1u] = {0};
    uint8_t frame[PLXD_MTU], *reply = frame + HEADER + 8u;
    if (len <= 16u || len > 16u + PLX_MAX_TOPIC || memchr(b + 16, 0, len - 16u)) {
        return false;
    }
    memcpy(name, b + 16, len - 16u);
    unsigned wire = (unsigned)get(b, 4u);
    int status = install(n, id, wire, serial, (unsigned)get(b + 4, 4u), get(b + 8, 8u), name);
    put(reply, wire, 4u);
    reply[4] = (uint8_t)-status;
    return send_frame(n, id, BIND_ACK, serial, frame, 5u);
}

static bool accept_binding(plxd_net_t *n, unsigned peer, unsigned route, uint64_t serial, int rc)
{
    edge_t *e = find_edge(n, route, peer);
    if (!e || serial != e->serial) {
        return false;
    }
    if (rc) {
        n->demand->rejected++;
        e->retry = n->now + 1000000u;
    } else if (e->target.revision != serial) {
        if (!e->target.revision) {
            n->demand->targets++;
        }
        plxd_sets_target(n->sets, route, &e->target, serial);
    }
    return true;
}

static void send_commands(plxd_net_t *n)
{
    plxd_set_tx_t tx;
    unsigned active[64];
    uint8_t frame[PLXD_MTU], *b = frame + HEADER + 8u;
    unsigned count = plxd_sets_pending(n->sets, active, 64u, &n->demand->cursor);
    for (unsigned i = 0; i < count; ++i) {
        unsigned route = active[i];
        if (!plxd_sets_send(n->sets, route, &tx)) {
            continue;
        }
        put(b, route, 4u);
        memcpy(b + 12, tx.data, tx.len);
        while (tx.targets) {
            unsigned peer = 1u + __builtin_ctzll(tx.targets);
            uint64_t serial = tx.revisions[peer];
            edge_t *e = find_edge(n, route, peer);
            tx.targets &= tx.targets - 1u;
            if (!e || !plxd_allowed(n, peer)) {
                plxd_sets_ack(n->sets, route, peer, tx.id, serial, PLX_ERR_DELIVERY);
                continue;
            }
            if (e->command != tx.id) {
                e->command = tx.id;
                e->resend = e->deadline = 0u;
            }
            put(b + 4, serial, 8u);
            if (e->deadline && n->now >= e->deadline) {
                if (plxd_sets_ack(n->sets, route, peer, tx.id, serial, PLX_ERR_DELIVERY)) {
                    n->unconfirmed++;
                    send_frame(n, peer, CANCEL, tx.id, frame, 12u);
                }
            } else if (n->now >= e->resend && plxd_flow_due(&n->flow, peer, false) <= n->now) {
                if (!e->deadline) {
                    e->deadline = n->now + n->cfg.lease_us;
                }
                send_frame(n, peer, COMMAND, tx.id, frame, 12u + tx.len);
                e->resend = n->now + RETRY_US;
            }
        }
    }
}

static bool receive_command(plxd_net_t *n, unsigned id, unsigned type, uint64_t seq,
                            const uint8_t *b, size_t len)
{
    if (len < 12u || len > 12u + PLX_SET_REMOTE_MAX) {
        return false;
    }
    unsigned wire = (unsigned)get(b, 4u);
    uint64_t serial = get(b + 4, 8u);
    if (!wire || wire > PLXD_META_COUNT || !serial) {
        return false;
    }
    if (type == RECEIPT) {
        return len == 13u && find_edge(n, wire, id) &&
               plxd_sets_ack(n->sets, wire, id, seq, serial, -(int)b[12]);
    }
    mirror_t *m = lookup(&n->demand->peers[id], wire);
    if (!m || seq < m->command || len - 12u > plx_payload_limit(m->size)) {
        return false;
    }
    if (type == CANCEL) {
        if (len != 12u) {
            return false;
        }
        if (seq > m->command) {
            m->command = seq;
            m->status = PLX_ERR_DELIVERY;
        }
        return true;
    }
    int rc = m->status;
    if (seq > m->command) {
        rc = serial > m->serial ? PLX_ERR_NOTFOUND :
             plxd_sets_take(n->sets, m->route, serial, b + 12, len - 12u);
        if (rc != PLX_ERR_BUSY) {
            m->command = seq;
            m->status = rc;
        }
    }
    uint8_t frame[PLXD_MTU], *reply = frame + HEADER + 8u;
    memcpy(reply, b, 12u);
    reply[12] = (uint8_t)-rc;
    return send_frame(n, id, RECEIPT, seq, frame, 13u);
}

static void send_samples(plxd_net_t *n, unsigned id)
{
    session_t *p = &n->demand->peers[id];
    uint8_t frame[PLXD_MTU], *b = frame + HEADER + 8u;
    if (plxd_flow_due(&n->flow, id, true) > n->now) {
        return;
    }
    for (unsigned i = 0; i < p->used; ++i) {
        p->cursor %= p->used;
        edge_t *e = p->edges[p->cursor++];
        if (!e->target.revision) {
            continue;
        }
        uint64_t v = plx_backend_committed(e->source->mapped);
        if (!v || (v == e->sent && n->now - e->refreshed < n->cfg.refresh_us)) {
            continue;
        }
        plx_snapshot_t snap;
        if (plx_backend_snapshot_entry(n->ctx, e->source->mapped, b + SAMPLE_HEADER,
                                       BODY - SAMPLE_HEADER, &snap)) {
            n->oversize++;
            continue;
        }
        put(b, e->source->route, 4u);
        put(b + 4, snap.version, 8u);
        put(b + 12, snap.age_ns, 8u);
        put(b + 20, snap.len, 2u);
        if (send_frame(n, id, SAMPLE, ++n->seq, frame, SAMPLE_HEADER + snap.len)) {
            e->sent = snap.version;
            e->refreshed = n->now;
            n->packets++;
            n->items++;
            n->bytes += HEADER + 8u + SAMPLE_HEADER + snap.len;
        }
        break;
    }
}

static bool receive_sample(plxd_net_t *n, unsigned id, const uint8_t *b, size_t len)
{
    if (len < SAMPLE_HEADER || get(b + 20, 2u) != len - SAMPLE_HEADER) {
        return false;
    }
    mirror_t *m = lookup(&n->demand->peers[id], (unsigned)get(b, 4u));
    uint64_t version = get(b + 4, 8u);
    if (!m || !version || len - SAMPLE_HEADER > plx_payload_limit(m->size)) {
        return false;
    }
    if (version <= m->version) {
        n->duplicates++;
        return true;
    }
    n->ctx->shm.age_ns = get(b + 12, 8u);
    n->ctx->shm.source_version = version;
    n->ctx->shm.source_boot = m->boot;
    if (plx_backend_publish_entry(n->ctx, m->mapped, b + SAMPLE_HEADER, len - SAMPLE_HEADER)) {
        n->drops++;
    } else {
        m->version = version;
        n->applied++;
    }
    return true;
}

bool plxd_demand_input(plxd_net_t *n, unsigned peer, unsigned type, uint64_t seq,
                       const uint8_t *b, size_t len)
{
    demand_t *d = n->demand;
    session_t *p = &d->peers[peer];
    switch (type) {
    case INTEREST:
        return receive_interest(n, peer, seq, b, len);
    case INTEREST_ACK:
        if (seq != d->revision || len != 2u || get(b, 2u) > d->count || get(b, 2u) < p->offset) {
            return false;
        }
        p->offset = (unsigned)get(b, 2u);
        p->retry = 0u;
        if (p->offset == d->count) {
            p->acknowledged = seq;
        }
        return true;
    case BIND:
        return receive_binding(n, peer, seq, b, len);
    case BIND_ACK:
        return len == 5u && accept_binding(n, peer, (unsigned)get(b, 4u), seq, -(int)b[4]);
    case SAMPLE:
        return receive_sample(n, peer, b, len);
    case COMMAND:
    case RECEIPT:
    case CANCEL:
        return receive_command(n, peer, type, seq, b, len);
    default:
        return false;
    }
}

void plxd_demand_tick(plxd_net_t *n, bool sync)
{
    demand_t *d = n->demand;
    unsigned id;
    if (plxd_sets_changed(n->sets) || !d->revision) {
        uint64_t old = d->revision;
        if (plxd_sets_patterns(n->sets, &d->patterns, &d->count, &d->revision)) {
            d->revision = 0;
            return;
        }
        if (d->revision != old) {
            PLXD_EACH(id) {
                d->peers[id].offset = d->peers[id].retry = 0;
            }
        }
    }
    send_commands(n);
    EACH_PEER(n, id) {
        if (!plxd_allowed(n, id)) {
            continue;
        }
        send_interest(n, id);
        reconcile(n, id);
        if (sync) {
            send_bindings(n, id);
            send_samples(n, id);
        }
    }
}

void plxd_demand_report(plxd_net_t *n)
{
    demand_t *d = n->demand;
    fprintf(stderr, "plexusd: demand exports=%u imports=%u targets=%" PRIu64
            " rejected=%" PRIu64 " control=%" PRIu64 "\n",
            atomic_load(&d->published), atomic_load(&d->imported), d->targets, d->rejected, d->controls);
}
