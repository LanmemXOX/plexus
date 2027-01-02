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
#define SAMPLE_HEADER 20u
/* BIND 的规格字段高位标识定长，其余位是字节数，包括 0。 */
#define FIXED_SIZE UINT32_C(0x80000000)
#define AGE_LIMIT UINT64_C(0xffffffffffff)
#define SAMPLE_BURST 28u
_Static_assert(BODY - SAMPLE_HEADER == PLX_SET_REMOTE_MAX, "maximum data payload");
#define MAX_PATTERNS UINT16_MAX

typedef struct source_s {
    char name[PLX_MAX_TOPIC + 1u];
    unsigned route, size, wire_size;
    plx_shm_topic_t *mapped;
    struct edge_s *targets;
    plx_meta_t *first_write;
    struct source_s *next;
    uint64_t deadline;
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
    unsigned route, size, fixed;
    uint64_t boot, version, command, serial;
    int status;
} mirror_t;

typedef struct session_s {
    plxd_pattern_t *patterns, *staging;
    unsigned count, receiving, total, scanned, suffix;
    uint64_t revision, incoming, acknowledged, retry;
    unsigned offset, listed;
    edge_t **edges;
    unsigned used, capacity, cursor, offer;
    bool pending;
    mirror_t **pages[256];
} session_t;

typedef struct plxd_demand_s {
    source_t *sources, *pending;
    unsigned checked;
    _Atomic(source_t *) by_route[PLXD_META_COUNT + 1u];
    mirror_t *mirrors[PLXD_META_COUNT + 1u];
    _Atomic unsigned published, imported;
    session_t peers[PLXD_IDS + 1u];
    plxd_pattern_t *patterns;
    unsigned count, cursor, prefix, suffix, next_peer;
    uint64_t previous;
    uint64_t owners, revision, rejected, targets, controls;
    uint64_t data_errors, control_errors, deferred, receipt_count;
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

void plxd_demand_register(plxd_net_t *n, const char *name, int route, uint64_t size,
                          plx_meta_t *first_write)
{
    demand_t *d = n->demand;
    if (route < 0) {
        d->imported++;
    } else {
        unsigned i = atomic_load(&d->published);
        source_t *src = &d->sources[i];
        src->first_write = first_write;
        if (first_write) {
            first_write->discovery_ms = (uint32_t)(n->cfg.lease_us / 1000u);
        }
        src->size = (unsigned)size;
        uint32_t fixed = first_write ? atomic_load(&first_write->fixed_length) : 0u;
        src->wire_size = fixed ? FIXED_SIZE | (fixed - 1u) : src->size;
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
    bool data = type == SAMPLE || type == COMMAND;
    if (!n->flow.hop[id]) {
        /* The response path may converge after the inbound path.
         * The peer retries its unacknowledged request. */
        n->demand->deferred++;
        return false;
    }
    bool ok = plxd_send(n, id, type, n->peers[id].remote, seq, frame, len + 8u);
    if (!ok) {
        n->demand->data_errors += data;
        n->demand->control_errors += !data;
    } else {
        n->demand->controls += !data;
        n->demand->receipt_count += type == RECEIPT;
    }
    return ok;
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
    size_t off = 16;
    if (!(d->owners & PLXD_BIT(id)) || !d->revision || p->acknowledged == d->revision ||
        p->retry > n->now || (!d->count && !p->listed)) {
        return;
    }
    /* Retain unchanged prefix/suffix only against a confirmed base.
     * A lost final receipt, skipped generation or reconnect gets a full page. */
    bool delta = d->previous && p->acknowledged == d->previous;
    unsigned first = delta ? d->prefix : 0u;
    unsigned suffix = delta ? d->suffix : 0u;
    put(b, d->count, 2u);
    put(b + 2, p->offset, 2u);
    put(b + 4, first, 2u);
    put(b + 6, suffix, 2u);
    put(b + 8, delta ? d->previous : 0u, 8u);
    for (unsigned i = p->offset; i < d->count - suffix; ++i) {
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
    if (len < 16u || seq < p->revision || seq < p->incoming) {
        return false;
    }
    unsigned total = (unsigned)get(b, 2u), start = (unsigned)get(b + 2, 2u);
    unsigned first = (unsigned)get(b + 4, 2u), suffix = (unsigned)get(b + 6, 2u);
    uint64_t base = get(b + 8, 8u);
    if (total > MAX_PATTERNS || first > start || start + suffix > total) {
        return false;
    }
    if (seq > p->incoming) {
        if (start != first || first + suffix > p->count ||
            ((base || first || suffix) && (!base || base != p->revision))) {
            return false;
        }
        plxd_pattern_t *list = calloc(total ? total : 1u, sizeof(*list));
        if (!list) {
            return false;
        }
        if (first) {
            memcpy(list, p->patterns, first * sizeof(*list));
        }
        if (suffix) {
            memcpy(list + total - suffix, p->patterns + p->count - suffix, suffix * sizeof(*list));
        }
        free(p->staging);
        p->staging = list;
        p->incoming = seq;
        p->total = total;
        p->receiving = first;
        p->suffix = suffix;
    }
    if (p->total != total || p->suffix != suffix || start > p->receiving) {
        return false;
    }
    if (start == p->receiving && p->revision < seq) {
        unsigned count = start;
        for (size_t off = 16; off < len;) {
            if (count + suffix >= total || len - off < 9u) {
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
        if (count + suffix == total) {
            p->receiving = total;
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
    unsigned owner = 0, fixed = 0;
    if (size & FIXED_SIZE) {
        size &= ~FIXED_SIZE;
        if (size > PLX_MAX_PAYLOAD) {
            return PLX_ERR_INVAL;
        }
        fixed = size + 1u;
        size = (unsigned)plx_write_size(size);
    }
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
        *m = (mirror_t){.boot = n->boots[peer], .mapped = mapped, .route = route,
                        .size = size, .fixed = fixed};
    } else if (m->size != size || m->fixed != fixed) {
        return PLX_ERR_INVAL;
    }
    p->pages[page][(wire - 1u) % 256u] = m;
    m->serial = serial;
    plxd_sets_confirm(n->sets, route, serial, m->boot, floor);
    return PLX_OK;
}

/* One bounded group per frame, acknowledged per concrete registration.
 * A full receiver can decline one name without blocking any other edge. */
#define BIND_HEADER 25u
#define BIND_RESULT 13u
static void send_bindings(plxd_net_t *n, unsigned id)
{
    session_t *p = &n->demand->peers[id];
    uint8_t frame[PLXD_MTU], *b = frame + HEADER + 8u;
    unsigned left = p->used, budget = 4u;
    while (left && budget--) {
        size_t used = 0u;
        while (left) {
            p->offer %= p->used;
            edge_t *e = p->edges[p->offer];
            if (e->target.revision != e->serial && n->now >= e->retry) {
                size_t len = strlen(e->source->name);
                if (used + BIND_HEADER + len > BODY) {
                    break;
                }
                uint8_t *item = b + used;
                put(item, e->source->route, 4u);
                put(item + 4, e->source->wire_size, 4u);
                put(item + 8, e->floor, 8u);
                put(item + 16, e->serial, 8u);
                item[24] = (uint8_t)len;
                memcpy(item + BIND_HEADER, e->source->name, len);
                used += BIND_HEADER + len;
                e->retry = n->now + (n->cfg.tick_us > 5u * RETRY_US ? n->cfg.tick_us : 5u * RETRY_US);
            }
            --left;
            ++p->offer;
        }
        if (used) {
            send_frame(n, id, BIND, ++n->seq, frame, used);
        }
    }
}

static bool receive_binding(plxd_net_t *n, unsigned id, uint64_t seq, const uint8_t *b, size_t len)
{
    uint8_t frame[PLXD_MTU], *reply = frame + HEADER + 8u;
    size_t used = 0u;
    for (size_t off = 0; off < len;) {
        if (len - off < BIND_HEADER || !b[off + 24] || b[off + 24] > PLX_MAX_TOPIC ||
            len - off - BIND_HEADER < b[off + 24] || memchr(b + off + BIND_HEADER, 0, b[off + 24])) {
            return false;
        }
        off += BIND_HEADER + b[off + 24];
    }
    for (size_t off = 0; off < len;) {
        const uint8_t *item = b + off;
        char name[PLX_MAX_TOPIC + 1u] = {0};
        unsigned wire = (unsigned)get(item, 4u);
        uint64_t serial = get(item + 16, 8u);
        memcpy(name, item + BIND_HEADER, item[24]);
        int rc = install(n, id, wire, serial, (unsigned)get(item + 4, 4u), get(item + 8, 8u), name);
        put(reply + used, wire, 4u);
        put(reply + used + 4, serial, 8u);
        reply[used + 12] = (uint8_t)-rc;
        used += BIND_RESULT;
        off += BIND_HEADER + item[24];
    }
    return used && send_frame(n, id, BIND_ACK, seq, frame, used);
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

static uint64_t send_commands(plxd_net_t *n)
{
    uint64_t next = UINT64_MAX;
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
            } else if (n->flow.hop[peer] && n->now >= e->resend && plxd_flow_due(&n->flow, peer, false) <= n->now) {
                if (!e->deadline) {
                    e->deadline = n->now + n->cfg.lease_us;
                }
                send_frame(n, peer, COMMAND, tx.id, frame, 12u + tx.len);
                e->resend = n->now + RETRY_US;
            }
            if (n->flow.hop[peer]) {
                uint64_t due = plxd_flow_due(&n->flow, peer, false);
                if (due < e->resend) {
                    due = e->resend;
                }
                if (e->deadline && e->deadline < due) {
                    due = e->deadline;
                }
                if (due > n->now && due < next) {
                    next = due;
                }
            }
        }
    }
    return next;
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
    if (!m || seq < m->command || len - 12u > plx_payload_limit(m->size) ||
        !plx_length_matches(m->fixed, len - 12u)) {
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

/* Refresh and change notifications share one rotating scan. Debit the
 * actual frame length on the selected path. Commit cursors only on send. */
static bool send_samples(plxd_net_t *n, unsigned id)
{
    session_t *p = &n->demand->peers[id];
    uint8_t frame[PLXD_MTU], *b = frame + HEADER + 8u;
    size_t limit = plxd_flow_frame_limit(&n->flow, id);
    size_t body = limit > HEADER + 8u ? limit - HEADER - 8u : 0u;
    unsigned left = p->used, budget = limit ? 1u : SAMPLE_BURST;
    bool sent = false;
    if (!limit) {
        body = BODY;
    }
    struct {
        edge_t *edge;
        uint64_t version;
    } packed[BODY / SAMPLE_HEADER];

    p->pending = limit && left;
    if (plxd_flow_due(&n->flow, id, true) > n->now) {
        return false;
    }
    while (left && budget-- && plxd_flow_due(&n->flow, id, false) <= n->now) {
        size_t used = 0u;
        unsigned count = 0u;
        unsigned start = p->cursor;
        while (left && (!count || used + SAMPLE_HEADER <= body)) {
            p->cursor %= p->used;
            edge_t *e = p->edges[p->cursor];
            uint64_t v = e->target.revision ? plx_backend_committed(e->source->mapped) : 0u;
            if (v && (v != e->sent || n->now - e->refreshed >= n->cfg.refresh_us)) {
                plx_snapshot_t snap;
                uint8_t *item = b + used;
                size_t room = (count ? body : BODY) - used - SAMPLE_HEADER;
                int rc = plx_backend_snapshot_entry(n->ctx, e->source->mapped, item + SAMPLE_HEADER,
                                                     room, &snap);
                if (rc && count) {
                    break;
                }
                if (!rc) {
                    put(item, e->source->route, 4u);
                    put(item + 4, snap.version, 8u);
                    put(item + 12, snap.age_ns < AGE_LIMIT ? snap.age_ns : AGE_LIMIT, 6u);
                    put(item + 18, snap.len, 2u);
                    packed[count].edge = e;
                    packed[count++].version = snap.version;
                    used += SAMPLE_HEADER + snap.len;
                } else {
                    n->oversize++;
                }
            }
            ++p->cursor;
            --left;
        }
        if (count) {
            if (!send_frame(n, id, SAMPLE, ++n->seq, frame, used)) {
                p->cursor = start;
                p->pending = false;
                return sent;
            }
            sent = true;
            for (unsigned j = 0; j < count; ++j) {
                packed[j].edge->sent = packed[j].version;
                packed[j].edge->refreshed = n->now;
            }
            n->packets++;
            n->items += count;
            n->bytes += HEADER + 8u + used;
        }
    }
    p->pending = limit && left;
    return sent;
}

/* Verify the complete datagram before changing any shared memory. */
static bool receive_sample(plxd_net_t *n, unsigned id, const uint8_t *b, size_t len)
{
    session_t *p = &n->demand->peers[id];
    if (!len || len > BODY) {
        return false;
    }
    for (size_t off = 0; off < len;) {
        if (len - off < SAMPLE_HEADER) {
            return false;
        }
        mirror_t *m = lookup(p, (unsigned)get(b + off, 4u));
        size_t size = (size_t)get(b + off + 18, 2u);
        if (!m || !get(b + off + 4, 8u) || size > plx_payload_limit(m->size) ||
            !plx_length_matches(m->fixed, size) || size > len - off - SAMPLE_HEADER) {
            return false;
        }
        off += SAMPLE_HEADER + size;
    }
    for (size_t off = 0; off < len;) {
        const uint8_t *item = b + off;
        mirror_t *m = lookup(p, (unsigned)get(item, 4u));
        uint64_t version = get(item + 4, 8u);
        size_t size = (size_t)get(item + 18, 2u);
        off += SAMPLE_HEADER + size;
        if (version <= m->version) {
            n->duplicates++;
            continue;
        }
        n->ctx->shm.age_ns = get(item + 12, 6u);
        n->ctx->shm.source_version = version;
        n->ctx->shm.source_boot = m->boot;
        if (plx_backend_publish_entry(n->ctx, m->mapped, item + SAMPLE_HEADER, size)) {
            n->drops++;
        } else {
            m->version = version;
            n->applied++;
        }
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
        if (!len || len % BIND_RESULT) {
            return false;
        }
        for (size_t i = 0; i < len; i += BIND_RESULT) {
            accept_binding(n, peer, (unsigned)get(b + i, 4u), get(b + i + 4, 8u), -(int)b[i + 12]);
        }
        return true;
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

/* Only auto-created sources wait for already advertised interests. Do not
 * block the network worker or serialize independent initial registrations. */
static void finish_discovery(plxd_net_t *n, unsigned scanned)
{
    demand_t *d = n->demand;
    unsigned count = atomic_load(&d->published);
    while (d->checked < count) {
        source_t *src = &d->sources[d->checked++];
        if (src->first_write) {
            src->deadline = n->now + n->cfg.lease_us;
            src->next = d->pending;
            d->pending = src;
        }
    }
    source_t **link = &d->pending;
    while (*link) {
        source_t *src = *link;
        bool ready = src < d->sources + scanned;
        for (edge_t *e = src->targets; ready && e; e = e->next) {
            ready = e->target.revision == e->serial;
        }
        if (ready || n->now >= src->deadline) {
            plxd_source_ready(src->first_write);
            *link = src->next;
        } else {
            link = &src->next;
        }
    }
}

uint64_t plxd_demand_tick(plxd_net_t *n, bool sync)
{
    demand_t *d = n->demand;
    unsigned id;
    if (plxd_sets_changed(n->sets) || !d->revision) {
        uint64_t rev = d->revision;
        plxd_pattern_t *list = NULL;
        unsigned count = 0u;
        if (plxd_sets_patterns(n->sets, &list, &count, &rev)) {
            d->revision = 0;
            return UINT64_MAX;
        }
        if (rev != d->revision) {
            unsigned common = count < d->count ? count : d->count;
            unsigned first = 0u, suffix = 0u;
            while (first < common && list[first].serial == d->patterns[first].serial) {
                ++first;
            }
            while (first + suffix < common &&
                   list[count - 1u - suffix].serial == d->patterns[d->count - 1u - suffix].serial) {
                ++suffix;
            }
            free(d->patterns);
            d->patterns = list;
            d->count = count;
            d->prefix = first;
            d->suffix = suffix;
            d->previous = d->revision;
            d->revision = rev;
            PLXD_EACH(id) {
                session_t *p = &d->peers[id];
                p->offset = d->previous && p->acknowledged == d->previous ? first : 0u;
                p->retry = 0u;
            }
        }
    }
    unsigned scanned = atomic_load(&d->published);
    uint64_t served = 0u;
    unsigned rotate = 0u;
    if (n->flow.pub_turn) {
        /* Reserve a turn only on the saturated egress. Other links
         * continue to serve their own commands first. */
        for (unsigned i = 0u; i < PLXD_IDS; ++i) {
            id = 1u + (i + d->next_peer) % PLXD_IDS;
            unsigned hop = n->flow.hop[id];
            if (hop && (n->flow.pub_turn & PLXD_BIT(hop)) && plxd_allowed(n, id) &&
                (sync || d->peers[id].pending)) {
                served |= PLXD_BIT(id);
                if (send_samples(n, id) && !rotate) {
                    rotate = id;
                }
            }
        }
    }
    uint64_t next = send_commands(n);
    for (unsigned i = 0u; i < PLXD_IDS; ++i) {
        id = 1u + (i + d->next_peer) % PLXD_IDS;
        if (id == SELF(n) || !n->flow.hop[id] || !plxd_allowed(n, id)) {
            continue;
        }
        send_interest(n, id);
        reconcile(n, id);
        session_t *p = &d->peers[id];
        if (p->count && p->scanned < scanned) {
            scanned = p->scanned;
        }
        if (sync) {
            send_bindings(n, id);
        }
        if ((sync || p->pending) && !(served & PLXD_BIT(id))) {
            if (send_samples(n, id) && !rotate) {
                rotate = id;
            }
        }
        if (p->pending) {
            uint64_t due = plxd_flow_due(&n->flow, id, true);
            if (due < next) {
                next = due;
            }
        }
    }
    finish_discovery(n, scanned);
    if (rotate) {
        d->next_peer = rotate % PLXD_IDS;
    }
    return next;
}

void plxd_demand_report(plxd_net_t *n)
{
    demand_t *d = n->demand;
    fprintf(stderr, "plexusd: demand exports=%u imports=%u targets=%" PRIu64
            " rejected=%" PRIu64 " control=%" PRIu64
            " data_errors=%" PRIu64 " control_errors=%" PRIu64 " no_path=%" PRIu64
            " receipts=%" PRIu64 "\n",
            atomic_load(&d->published), atomic_load(&d->imported), d->targets, d->rejected,
            d->controls, d->data_errors, d->control_errors, d->deferred, d->receipt_count);
    unsigned id;
    PLXD_EACH(id) {
        const plxd_egress_t *e = &n->link.egress[id];
        if (e->frames) {
            fprintf(stderr, "plexusd: egress dst=%u frames=%" PRIu64 " bytes=%" PRIu64
                    " control=%" PRIu64 " control_bytes=%" PRIu64 "\n",
                    id, e->frames, e->bytes, e->control, e->control_bytes);
        }
    }
}
