/* Exercise all 64 IDs with the production probe, LSA, and forwarding code.
 * The virtual transport models a line. No 64-process performance claim. */
#include "daemon/flow.h"
#include "daemon/wire.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "mesh check failed at %d\n", __LINE__); exit(1); } } while (0)

static plxd_config_t s_cfg[PLXD_IDS + 1u];
static plxd_link_t s_link[PLXD_IDS + 1u];
static plxd_flow_t s_flow[PLXD_IDS + 1u];
static unsigned s_delivered, s_hops;
static uint64_t s_now;
static bool s_cut;

/* Each hop receives a private copy just as with a UDP datagram. */
bool plxd_link_send(plxd_link_t *link, unsigned dst, const uint8_t *bytes, size_t size)
{
    uint8_t buf[PLXD_MTU];
    unsigned src = link->cfg->local;
    enum plxd_ingress result;

    CHECK(dst && dst <= PLXD_IDS && size <= sizeof(buf));
    CHECK(src + 1u == dst || dst + 1u == src);
    if (s_cut && src + dst == 65u) {
        return true;
    }
    memcpy(buf, bytes, size);
    if (buf[5] == EXT) {
        CHECK(size == PLXD_MTU && buf[7] == PLXD_IDS - 1u - s_hops && buf[6] == src);
        s_hops++;
    }
    result = plxd_flow_input(&s_flow[dst], &src, buf, size, s_now, true);
    if (result == PLXD_LOCAL) {
        CHECK(buf[5] == EXT && src == buf[10] && dst == buf[11] && buf[size - 1u] == 0xacu);
        s_delivered++;
    }
    return true;
}

static void advance(unsigned ticks)
{
    unsigned i;

    while (ticks--) {
        s_now += 100000u;
        PLXD_EACH(i) {
            plxd_flow_tick(&s_flow[i], s_now);
        }
    }
}

static void traverse(unsigned src, unsigned dst)
{
    uint8_t buf[PLXD_MTU] = {'P', 'L', 'X', '1', WIRE_VERSION, EXT};

    s_hops = s_delivered = 0u;
    put(buf + 8u, sizeof(buf) - HEADER, 2u);
    buf[10] = (uint8_t)src;
    buf[11] = (uint8_t)dst;
    buf[sizeof(buf) - 1u] = 0xacu;
    CHECK(s_flow[src].mesh.routes[dst].hops == PLXD_IDS - 1u);
    CHECK(plxd_flow_send(&s_flow[src], dst, buf, sizeof(buf), s_now));
    CHECK(s_hops == PLXD_IDS - 1u && s_delivered == 1u);
}

int main(void)
{
    unsigned i;

    PLXD_EACH(i) {
        plxd_config_t *cfg = &s_cfg[i];
        cfg->mesh = PLXD_MESH_AUTO;
        cfg->nodes = UINT64_MAX;
        cfg->domains = 1u;
        cfg->local = i;
        cfg->tick_us = 100000u;
        cfg->lease_us = 600000u;
        if (i > 1u) {
            cfg->candidates |= PLXD_BIT(i - 1u);
        }
        if (i < PLXD_IDS) {
            cfg->candidates |= PLXD_BIT(i + 1u);
        }
        s_link[i].cfg = cfg;
        plxd_flow_init(&s_flow[i], &s_link[i], i, true);
    }
    advance(4u);
    traverse(1u, PLXD_IDS);
    traverse(PLXD_IDS, 1u);
    s_cut = true;
    advance(8u);
    CHECK(!s_flow[1].hop[PLXD_IDS] && !s_flow[PLXD_IDS].hop[1]);
    s_cut = false;
    advance(5u);
    traverse(1u, PLXD_IDS);
    puts("64 virtual nodes, 63 simulated hops in both directions, partition and recovery");
    return 0;
}
