/* Bidirectional link discovery and bounded link-state flooding. Only the
 * network worker changes the graph, and only its timer computes paths. */
#include "mesh.h"
#include "wire.h"

#include <inttypes.h>
#include <stdio.h>
#include <string.h>

#define LSA_PREFIX (HEADER + 8u)
#define EDGE_BYTES 9u
#define MAX_COST 10000000u
_Static_assert(LSA_PREFIX + (PLXD_IDS - 1u) * EDGE_BYTES <= PLXD_MTU, "LSA fits");
_Static_assert(PLXD_IDS * MAX_COST < UINT32_MAX, "bounded path cost");

static unsigned plxd_first(uint64_t mask)
{
    return 1u + (unsigned)__builtin_ctzll(mask);
}

/* Quantize the delay component so that scheduler noise on short links
 * does not cause continual route churn. Rates are configured kbit/s. */
void plxd_mesh_edge(plxd_mesh_t *m, const plxd_config_t *cfg, unsigned id,
                    bool live, uint64_t rtt, uint64_t jitter, unsigned penalty)
{
    plxd_row_t *row = &m->rows[cfg->local];
    plxd_edge_t *edge = &row->edge[id];
    uint32_t rate = cfg->kbps[id];
    uint64_t cost;

    if (!live) {
        if (row->mask & PLXD_BIT(id)) {
            row->mask &= ~PLXD_BIT(id);
            m->dirty = true;
        }
        return;
    }
    cost = 1000u + ((rtt + jitter) / 4000u) * 2000u;
    if (rate) {
        cost += 9600000u / rate;
    }
    cost <<= penalty;
    if (cost > MAX_COST) {
        cost = MAX_COST;
    }
    if (!(row->mask & PLXD_BIT(id)) || cost != edge->cost || penalty != edge->penalty) {
        m->dirty = true;
    }
    row->mask |= PLXD_BIT(id);
    edge->cost = (uint32_t)cost;
    edge->kbps = rate;
    edge->penalty = (uint8_t)penalty;
}

static bool plxd_better(const plxd_route_path_t *a, const plxd_route_path_t *b)
{
    if (!b->next || a->cost != b->cost) {
        return !b->next || a->cost < b->cost;
    }
    return a->hops < b->hops || (a->hops == b->hops && a->next < b->next);
}

/* Compute from one immutable snapshot. Require both endpoints to report
 * an edge. A missing reverse advertisement cannot create a one-way path. */
static void plxd_compute(plxd_mesh_t *m, const plxd_config_t *cfg, bool quiet)
{
    plxd_route_path_t best[PLXD_IDS + 1u] = {{0}}, p;
    uint64_t remaining = cfg->nodes, edges;
    const plxd_edge_t *edge;
    unsigned src, dst, i;

    best[cfg->local].next = (uint8_t)cfg->local;
    while (remaining) {
        src = 0u;
        PLXD_EACH(i) {
            if ((remaining & PLXD_BIT(i)) && best[i].next && plxd_better(&best[i], &best[src])) {
                src = i;
            }
        }
        if (!src) {
            break;
        }
        remaining &= ~PLXD_BIT(src);
        edges = remaining & m->rows[src].mask;
        while (edges) {
            dst = plxd_first(edges);
            edges &= edges - 1u;
            if (!(m->rows[dst].mask & PLXD_BIT(src))) {
                continue;
            }
            edge = &m->rows[src].edge[dst];
            p = best[src];
            if (src == cfg->local) {
                p.next = (uint8_t)dst;
            }
            p.hops++;
            p.cost += edge->cost;
            if (edge->kbps && (!p.kbps || edge->kbps < p.kbps)) {
                p.kbps = edge->kbps;
            }
            if (p.penalty < edge->penalty) {
                p.penalty = edge->penalty;
            }
            if (plxd_better(&p, &best[dst])) {
                best[dst] = p;
            }
        }
    }
    PLXD_EACH(i) {
        if (i != cfg->local && (best[i].next != m->routes[i].next ||
            best[i].hops != m->routes[i].hops)) {
            m->changes++;
            if (!quiet) {
                fprintf(stderr, "plexusd: mesh dst=%u next=%u hops=%u cost=%u kbps=%u\n",
                        i, best[i].next, best[i].hops, best[i].cost, best[i].kbps);
            }
        }
    }
    memcpy(m->routes, best, sizeof(best));
    m->dirty = false;
}

/* Send only to live neighbors. In a dense graph peers listed by the
 * origin already receive a direct copy. The next refresh repairs loss. */
static void plxd_flood(plxd_mesh_t *m, plxd_link_t *link, uint8_t *buf, size_t size, uint64_t targets)
{
    unsigned hop;

    buf[6] = (uint8_t)link->cfg->local;
    while (targets) {
        hop = plxd_first(targets);
        targets &= targets - 1u;
        buf[11] = (uint8_t)hop;
        if (plxd_link_send(link, hop, buf, size)) {
            m->floods++;
        }
    }
}

void plxd_mesh_tick(plxd_mesh_t *m, plxd_link_t *link, uint64_t boot, uint64_t now, bool quiet)
{
    const plxd_config_t *cfg = link->cfg;
    plxd_row_t *own = &m->rows[cfg->local];
    uint8_t buf[PLXD_MTU] = {0};
    size_t off = LSA_PREFIX;
    unsigned i;

    PLXD_EACH(i) {
        plxd_row_t *row = &m->rows[i];
        if (row->expires && row->expires <= now) {
            row->expires = row->mask = 0u;
            m->dirty = true;
        }
    }
    if (m->dirty) {
        plxd_compute(m, cfg, quiet);
    }
    if (!own->mask) {
        return;
    }
    memcpy(buf, "PLX1", 4u);
    buf[4] = WIRE_VERSION;
    buf[5] = LINK_STATE;
    buf[7] = PLXD_IDS - 1u;
    buf[10] = (uint8_t)cfg->local;
    put(buf + 12u, cfg->catalog, 8u);
    put(buf + 20u, cfg->domains, 8u);
    put(buf + 36u, ++own->seq, 8u);
    put(buf + 44u, boot, 8u);
    put(buf + HEADER, own->mask, 8u);
    PLXD_EACH(i) {
        if (own->mask & PLXD_BIT(i)) {
            put(buf + off, own->edge[i].cost, 4u);
            put(buf + off + 4u, own->edge[i].kbps, 4u);
            buf[off + 8u] = own->edge[i].penalty;
            off += EDGE_BYTES;
        }
    }
    put(buf + 8u, off - HEADER, 2u);
    plxd_flood(m, link, buf, off, own->mask);
}

/* Only a new, fully validated advertisement refreshes the origin's
 * expiry. Keep sequence watermarks after expiry to reject stale repeats. */
bool plxd_mesh_receive(plxd_mesh_t *m, plxd_link_t *link, unsigned src, uint8_t *buf,
                       size_t size, uint64_t now)
{
    const plxd_config_t *cfg = link->cfg;
    uint64_t direct = m->rows[cfg->local].mask, mask, todo;
    uint64_t boot = get(buf + 44u, 8u), seq = get(buf + 36u, 8u);
    unsigned origin = buf[10], i;
    size_t off = LSA_PREFIX;
    plxd_row_t *row;
    plxd_edge_t edges[PLXD_IDS + 1u] = {{0}};

    if (!cfg->mesh || size < LSA_PREFIX || buf[6] != src || !buf[7] || buf[7] >= PLXD_IDS ||
        buf[11] != cfg->local || origin == cfg->local || !(direct & PLXD_BIT(src)) ||
        !(get(buf + 20u, 8u) & cfg->domains) || get(buf + 28u, 8u) || !boot || !seq) {
        return false;
    }
    mask = get(buf + HEADER, 8u);
    if ((mask & ~cfg->nodes) || (mask & PLXD_BIT(origin)) ||
        size != LSA_PREFIX + EDGE_BYTES * (size_t)__builtin_popcountll(mask)) {
        return false;
    }
    row = &m->rows[origin];
    if (row->retired == boot || (row->boot == boot && seq <= row->seq)) {
        m->duplicate++;
        return true;
    }
    todo = mask;
    while (todo) {
        i = plxd_first(todo);
        todo &= todo - 1u;
        edges[i].cost = (uint32_t)get(buf + off, 4u);
        edges[i].kbps = (uint32_t)get(buf + off + 4u, 4u);
        edges[i].penalty = buf[off + 8u];
        if (!edges[i].cost || edges[i].cost > MAX_COST || edges[i].penalty > 4u ||
            edges[i].kbps > 1000000000u) {
            return false;
        }
        off += EDGE_BYTES;
    }
    if (boot != row->boot) {
        row->retired = row->boot;
        row->boot = boot;
    }
    if (mask != row->mask || memcmp(row->edge, edges, sizeof(edges))) {
        m->dirty = true;
        memcpy(row->edge, edges, sizeof(edges));
        row->mask = mask;
    }
    row->seq = seq;
    row->expires = now + cfg->lease_us;
    m->unique++;
    if (--buf[7]) {
        plxd_flood(m, link, buf, size, direct & ~mask & ~PLXD_BIT(src) & ~PLXD_BIT(origin));
    }
    return true;
}
