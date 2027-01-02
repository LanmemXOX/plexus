/* Paths are selected on the heartbeat clock. Sending only indexes a next
 * hop. A relay never opens a topic or terminates an end-to-end transaction. */
#include "flow.h"
#include "wire.h"

#include <inttypes.h>
#include <stdio.h>
#include <string.h>

#define PROBE_SIZE (HEADER + 12u)
#define IP_UDP 28u
#define DIRECT 0u
#define BACKUP 1u
#define TO_RELAY 1u
#define FROM_RELAY 2u
#define RECOVERY 3u
#define MAX_PENALTY 4u
#define SET_BURST 8u

static unsigned plxd_min_rate(unsigned a, unsigned b)
{
    return !b || (a && a < b) ? a : b;
}

static uint64_t plxd_spacing(size_t size, unsigned kbps)
{
    return kbps ? ((uint64_t)(size + IP_UDP) * 8000u + kbps - 1u) / kbps : 0u;
}

static bool plxd_data(unsigned type)
{
    return type == EXT || type == SET || type == SAMPLE || type == COMMAND;
}

void plxd_flow_init(plxd_flow_t *f, plxd_link_t *link, uint64_t boot, bool quiet)
{
    unsigned i;

    f->link = link;
    f->boot = boot;
    f->quiet = quiet;
    PLXD_EACH(i) {
        f->hop[i] = link->cfg->mesh == PLXD_MESH_AUTO ? 0u : (uint8_t)i;
        f->paths[i][DIRECT].kbps = link->cfg->kbps[i];
    }
}

/* Probe sequence is the sender's monotonic clock. Only the matching echo
 * for this path and boot can alter quality. No clock sync is required. */
static void plxd_probe(plxd_flow_t *f, unsigned id, unsigned via, uint64_t now)
{
    const plxd_config_t *cfg = f->link->cfg;
    plxd_path_t *path = &f->paths[id][!!via];
    uint8_t buf[PROBE_SIZE] = {0};
    unsigned hop = via ? via : id;

    if (path->probe) {
        path->healthy = 0u;
        if (path->misses < RECOVERY) {
            path->misses++;
        }
        if (path->remote_boot && path->penalty < MAX_PENALTY) {
            path->penalty++;
        }
    }
    path->probe = now;
    path->sampled = path->sent;
    memcpy(buf, "PLX1", 4u);
    buf[4] = WIRE_VERSION;
    buf[5] = PROBE;
    buf[6] = (uint8_t)via;
    buf[7] = via ? TO_RELAY : 0u;
    put(buf + 8u, PROBE_SIZE - HEADER, 2u);
    buf[10] = (uint8_t)cfg->local;
    buf[11] = (uint8_t)id;
    put(buf + 12u, cfg->catalog, 8u);
    put(buf + 20u, f->boot, 8u);
    put(buf + 36u, now, 8u);
    put(buf + 44u, f->boot, 8u);
    put(buf + HEADER, cfg->kbps[hop], 4u);
    (void)plxd_link_send(f->link, hop, buf, sizeof(buf));
}

/* Compare counters at probe boundaries, including traffic lost with
 * otherwise healthy control packets. Do not equate idle time with loss. */
static void plxd_feedback(plxd_path_t *path, uint64_t now, const uint8_t *buf, uint64_t tick)
{
    uint64_t rtt = now - path->probe;
    uint64_t delta = rtt > path->rtt ? rtt - path->rtt : path->rtt - rtt;
    uint64_t boot = get(buf + 44u, 8u);
    uint64_t count = get(buf + HEADER + 4u, 8u);
    uint64_t sent = path->sampled - path->prev_sent;
    uint64_t arrived = count - path->prev_received;
    bool same = path->remote_boot == boot && count >= path->prev_received;
    bool defer = same && sent == 1u && !arrived && !path->pending;
    bool loss = same && !defer && arrived < sent - sent / 4u;

    path->probe = 0u;
    path->misses = 0u;
    path->kbps = (unsigned)get(buf + HEADER, 4u);
    /* A lone missing datagram gets one more probe for reordering. */
    path->pending = defer;
    if (!defer) {
        path->prev_sent = path->sampled;
        path->prev_received = count;
    }
    path->remote_boot = boot;
    path->jitter = same ? (3u * path->jitter + delta) / 4u : 0u;
    path->rtt = path->rtt ? (3u * path->rtt + rtt) / 4u : rtt;
    if (loss || path->rtt > tick / 2u) {
        path->healthy = 0u;
        if (path->penalty < MAX_PENALTY) {
            path->penalty++;
        }
    } else if (defer) {
        path->healthy = 0u;
    } else if (++path->healthy >= RECOVERY) {
        path->healthy = RECOVERY;
        if (path->penalty) {
            path->penalty--;
        }
    }
}

/* Publish a whole next-hop table between network batches. Direct probes
 * keep their counters even when another route currently wins. */
static void plxd_install(plxd_flow_t *f, uint64_t now)
{
    unsigned id;

    PLXD_EACH(id) {
        const plxd_route_path_t *r = &f->mesh.routes[id];
        plxd_path_t *path = &f->paths[id][BACKUP];
        if (id == f->link->cfg->local) {
            continue;
        }
        if (r->next != f->hop[id]) {
            if (f->hop[id] && r->next) {
                f->switches++;
            }
            f->hop[id] = r->next;
            f->pub_due[id] = now;
            path->ready = now;
        }
        path->kbps = r->kbps;
        path->penalty = r->penalty;
    }
}

/* A single missed round can switch to a working standby before a short
 * admission lease expires. Require consecutive healthy echoes to fail back. */
void plxd_flow_tick(plxd_flow_t *f, uint64_t now)
{
    const plxd_config_t *cfg = f->link->cfg;
    plxd_path_t *direct, *backup;
    unsigned id, via, next;

    PLXD_EACH(id) {
        via = cfg->via[cfg->local][id];
        if ((f->link->dynamic & PLXD_BIT(id)) && f->link->expires[id] <= now) {
            f->link->dynamic &= ~PLXD_BIT(id);
            memset(&f->paths[id][DIRECT], 0, sizeof(*direct));
            plxd_mesh_edge(&f->mesh, cfg, id, false, 0u, 0u, 0u);
        }
        if (!((cfg->candidates | f->link->dynamic) & PLXD_BIT(id)) || (!cfg->mesh && !via && !cfg->kbps[id])) {
            continue;
        }
        plxd_probe(f, id, 0u, now);
        direct = &f->paths[id][DIRECT];
        if (cfg->mesh) {
            plxd_mesh_edge(&f->mesh, cfg, id, direct->remote_boot && direct->misses < 2u,
                           direct->rtt, direct->jitter, direct->penalty);
        }
        if (!via) {
            continue;
        }
        plxd_probe(f, id, via, now);
        backup = &f->paths[id][BACKUP];
        next = f->hop[id];
        if (next == id && direct->misses && backup->remote_boot && !backup->misses) {
            next = via;
        } else if (next == via && (direct->healthy >= RECOVERY ||
                   (backup->misses && direct->remote_boot && !direct->misses))) {
            next = id;
        }
        if (next != f->hop[id]) {
            f->hop[id] = (uint8_t)next;
            f->pub_due[id] = now;
            f->switches++;
            if (!f->quiet) {
                fprintf(stderr, "plexusd: path peer=%u via=%u\n", id, next == id ? 0u : next);
            }
        }
    }
    if (cfg->mesh) {
        plxd_mesh_tick(&f->mesh, f->link, f->boot, now, f->quiet);
        if (cfg->mesh == PLXD_MESH_AUTO) {
            plxd_install(f, now);
        }
    }
}

uint64_t plxd_flow_due(const plxd_flow_t *f, unsigned id, bool pub)
{
    unsigned hop = f->hop[id];
    uint64_t due = f->paths[id][hop != id].ready;

    if (due < f->ready[hop]) {
        due = f->ready[hop];
    }
    return pub && due < f->pub_due[id] ? f->pub_due[id] : due;
}

/* UDP payload that fits in one sampling period, or zero when unmetered.
 * A single large item may exceed this soft cap, never the wire MTU. */
size_t plxd_flow_frame_limit(const plxd_flow_t *f, unsigned id)
{
    const plxd_config_t *cfg = f->link->cfg;
    unsigned hop = f->hop[id];
    const plxd_path_t *path = &f->paths[id][hop != id];
    unsigned rate = plxd_min_rate(cfg->kbps[hop], path->kbps);
    if (!rate) {
        return 0u;
    }
    uint64_t bytes = (cfg->sync_us * rate / 8000u) >> path->penalty;
    if (bytes <= IP_UDP) {
        return 1u;
    }
    return bytes - IP_UDP < PLXD_MTU ? (size_t)(bytes - IP_UDP) : PLXD_MTU;
}

static uint64_t debit(uint64_t due, uint64_t now, uint64_t cost)
{
    return (due > now ? due : now) + cost;
}

/* Source pacing is per physical egress and per end-to-end bottleneck.
 * Only committed sends consume the budget. Control and receipts bypass it. */
bool plxd_flow_send(plxd_flow_t *f, unsigned id, uint8_t *buf, size_t size, uint64_t now)
{
    const plxd_config_t *cfg = f->link->cfg;
    unsigned hop = f->hop[id];
    plxd_path_t *path = &f->paths[id][hop != id];
    uint64_t spacing;

    if (!hop) {
        return false;
    }
    if (cfg->mesh == PLXD_MESH_AUTO) {
        buf[6] = (uint8_t)cfg->local;
        buf[7] = f->mesh.routes[id].hops;
    } else {
        buf[6] = hop == id ? 0u : (uint8_t)hop;
        buf[7] = hop == id ? 0u : TO_RELAY;
    }
    if (!plxd_link_send(f->link, hop, buf, size)) {
        return false;
    }
    if (plxd_data(buf[5])) {
        path->sent++;
        if (cfg->mesh == PLXD_MESH_AUTO && hop != id) {
            f->paths[hop][DIRECT].sent++;
        }
        spacing = plxd_spacing(size, plxd_min_rate(cfg->kbps[hop], path->kbps));
        path->ready = debit(path->ready, now, spacing << path->penalty);
        f->ready[hop] = debit(f->ready[hop], now, plxd_spacing(size, cfg->kbps[hop]));
        if (buf[5] == EXT || buf[5] == SAMPLE) {
            uint64_t interval = cfg->demand && spacing ? spacing : cfg->sync_us;
            f->pub_due[id] = now + (interval << path->penalty);
            f->set_burst[hop] = 0u;
            f->pub_turn &= ~PLXD_BIT(hop);
        } else if (spacing && cfg->sync_us) {
            if (f->set_burst[hop] == SET_BURST) {
                f->set_burst[hop] = 0u;
                f->pub_turn &= ~PLXD_BIT(hop);
            }
            if (++f->set_burst[hop] == SET_BURST) {
                f->pub_turn |= PLXD_BIT(hop);
            }
        }
    }
    return true;
}

static enum plxd_ingress plxd_forward(plxd_flow_t *f, unsigned hop, uint8_t *buf, size_t size, uint64_t now)
{
    const plxd_config_t *cfg = f->link->cfg;
    unsigned rate = cfg->kbps[hop];
    uint64_t due = f->ready[hop];

    if (buf[5] == PROBE) {
        put(buf + HEADER, plxd_min_rate(rate, (unsigned)get(buf + HEADER, 4u)), 4u);
    }
    /* Allow one frame of jitter. No relay queue can retain stale values
     * or take ownership of a command. An unacknowledged SET retries. */
    if (plxd_data(buf[5]) && due > now + plxd_spacing(size, rate) + (cfg->demand ? cfg->sync_us : 0u)) {
        f->congested++;
        return PLXD_HANDLED;
    }
    if (cfg->mesh != PLXD_MESH_AUTO) {
        buf[7] = FROM_RELAY;
    }
    if (plxd_link_send(f->link, hop, buf, size)) {
        f->forwarded++;
        if (plxd_data(buf[5])) {
            f->ready[hop] = (due > now ? due : now) + plxd_spacing(size, rate);
            if (cfg->mesh == PLXD_MESH_AUTO) {
                f->paths[hop][DIRECT].sent++;
            }
        }
    }
    return PLXD_HANDLED;
}

/* During convergence, accept a transit packet only when our route
 * strictly reduces its remaining hop count. Never reflect a packet. */
static enum plxd_ingress plxd_transit(plxd_flow_t *f, unsigned *src, uint8_t *buf,
                                      size_t size, uint64_t now, bool admitted)
{
    const unsigned self = f->link->cfg->local;
    const unsigned from = buf[10], dst = buf[11], type = buf[5];
    const plxd_route_path_t *r = &f->mesh.routes[dst];
    bool control = type >= HELLO && type <= GRANT;
    bool business = type == SLOTS || (type >= FILTER && type <= OFFER) || (type >= EXT && type <= CANCEL);

    if (buf[6] != *src || !buf[7] || buf[7] >= PLXD_IDS || from == self ||
        !(f->mesh.rows[self].mask & PLXD_BIT(*src)) || (!control && !business) ||
        ((dst == self) != (buf[7] == 1u))) {
        return PLXD_INVALID;
    }
    if (plxd_data(type)) {
        f->paths[*src][DIRECT].received++;
    }
    if (dst == self) {
        *src = from;
        return PLXD_LOCAL;
    }
    if ((!control && !admitted) || !r->next || r->next == *src || r->next == from ||
        !r->hops || r->hops >= buf[7]) {
        return PLXD_INVALID;
    }
    buf[6] = (uint8_t)self;
    buf[7] = r->hops;
    return plxd_forward(f, r->next, buf, size, now);
}

/* Validate the physical neighbor before trusting a logical source. */
enum plxd_ingress plxd_flow_input(plxd_flow_t *f, unsigned *src, uint8_t *buf, size_t size,
                                  uint64_t now, bool admitted)
{
    const plxd_config_t *cfg = f->link->cfg;
    unsigned from, dst, via, type;
    plxd_path_t *path;
    bool probe;

    if (size < HEADER || memcmp(buf, "PLX1", 4u) || buf[4] != WIRE_VERSION ||
        get(buf + 8u, 2u) != size - HEADER || get(buf + 12u, 8u) != cfg->catalog) {
        return PLXD_INVALID;
    }
    from = buf[10];
    dst = buf[11];
    via = buf[6];
    type = buf[5];
    probe = type == PROBE || type == PROBE_REPLY;
    if (!from || from > PLXD_IDS || !dst || dst > PLXD_IDS || dst == from ||
        !(cfg->nodes & PLXD_BIT(from)) || !(cfg->nodes & PLXD_BIT(dst)) ||
        (probe && size != PROBE_SIZE)) {
        return PLXD_INVALID;
    }
    if (!*src) {
        plxd_link_t *link = f->link;
        if (cfg->leader || type != PROBE || via || buf[7] || dst != cfg->local ||
            ((cfg->candidates | link->dynamic) & PLXD_BIT(from)) ||
            !get(buf + 36u, 8u) || !get(buf + 44u, 8u) ||
            get(buf + 20u, 8u) != get(buf + 44u, 8u) || get(buf + 28u, 8u) ||
            get(buf + HEADER, 4u) > 1000000000u) {
            return PLXD_INVALID;
        }
        link->learned[from] = link->sender;
        link->dynamic |= PLXD_BIT(from);
        link->expires[from] = now + cfg->lease_us;
        *src = from;
    }
    if (type == LINK_STATE) {
        return plxd_mesh_receive(&f->mesh, f->link, *src, buf, size, now) ? PLXD_HANDLED : PLXD_INVALID;
    }
    if (cfg->mesh == PLXD_MESH_AUTO && !probe) {
        return plxd_transit(f, src, buf, size, now, admitted);
    }
    if (!via) {
        if (buf[7] || from != *src || dst != cfg->local) {
            return PLXD_INVALID;
        }
    } else if (cfg->via[from][dst] != via) {
        return PLXD_INVALID;
    } else if (via == cfg->local && buf[7] == TO_RELAY && from == *src) {
        if (!probe && !(type >= HELLO && type <= GRANT) &&
            (!admitted || !(type == SLOTS || (type >= FILTER && type <= OFFER) || (type >= EXT && type <= CANCEL)))) {
            return PLXD_INVALID;
        }
        return plxd_forward(f, dst, buf, size, now);
    } else if (via != *src || buf[7] != FROM_RELAY || dst != cfg->local) {
        return PLXD_INVALID;
    }

    path = &f->paths[from][!!via];
    if (type == PROBE) {
        buf[5] = PROBE_REPLY;
        buf[7] = via ? TO_RELAY : 0u;
        buf[10] = (uint8_t)dst;
        buf[11] = (uint8_t)from;
        put(buf + 44u, f->boot, 8u);
        put(buf + HEADER + 4u, path->received, 8u);
        (void)plxd_link_send(f->link, *src, buf, size);
        return PLXD_HANDLED;
    }
    if (type == PROBE_REPLY) {
        if (!path->probe || get(buf + 36u, 8u) != path->probe || get(buf + 20u, 8u) != f->boot) {
            return PLXD_INVALID;
        }
        if (f->link->dynamic & PLXD_BIT(from)) {
            f->link->expires[from] = now + cfg->lease_us;
        }
        plxd_feedback(path, now, buf, cfg->tick_us);
        return PLXD_HANDLED;
    }
    if (plxd_data(type)) {
        path->received++;
    }
    *src = from;
    return PLXD_LOCAL;
}

void plxd_flow_report(const plxd_flow_t *f, unsigned id)
{
    unsigned hop = f->hop[id];
    const plxd_path_t *p = &f->paths[id][hop != id];

    if (f->link->cfg->mesh) {
        const plxd_route_path_t *r = &f->mesh.routes[id];
        fprintf(stderr, "plexusd: topology dst=%u next=%u hops=%u cost=%u kbps=%u jitter_us=%" PRIu64 "\n",
                id, r->next, r->hops, r->cost, r->kbps, f->paths[id][DIRECT].jitter);
    }
    if (f->link->cfg->kbps[id] || f->link->cfg->via[f->link->cfg->local][id]) {
        fprintf(stderr, "plexusd: flow peer=%u via=%u kbps=%u rtt_us=%" PRIu64
                " divisor=%u sent=%" PRIu64 " missed=%u\n", id, hop == id ? 0u : hop,
                p->kbps, p->rtt, 1u << p->penalty, p->sent, p->misses);
    }
}
