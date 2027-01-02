/* The worker owns path probes and egress clocks independently of topic IDs. */
#ifndef PLXD_FLOW_H_
#define PLXD_FLOW_H_

#include "link.h"
#include "mesh.h"

typedef struct plxd_path_s {
    uint64_t probe, sent, received, sampled, prev_sent, prev_received;
    uint64_t remote_boot, rtt, jitter, ready;
    unsigned kbps, misses, healthy, penalty;
    bool pending;
} plxd_path_t;

typedef struct plxd_flow_s {
    plxd_link_t *link;
    uint64_t boot;
    plxd_mesh_t mesh;
    plxd_path_t paths[PLXD_IDS + 1u][2]; /* direct and via configured relay */
    uint8_t hop[PLXD_IDS + 1u];
    uint64_t ready[PLXD_IDS + 1u], pub_due[PLXD_IDS + 1u];
    uint8_t set_burst[PLXD_IDS + 1u];
    uint64_t pub_turn;
    uint64_t switches, forwarded, congested, delayed;
    bool quiet;
} plxd_flow_t;

enum plxd_ingress { PLXD_INVALID, PLXD_HANDLED, PLXD_LOCAL };

void plxd_flow_init(plxd_flow_t *f, plxd_link_t *link, uint64_t boot, bool quiet);
void plxd_flow_tick(plxd_flow_t *f, uint64_t now);
void plxd_flow_report(const plxd_flow_t *f, unsigned id);
size_t plxd_flow_frame_limit(const plxd_flow_t *f, unsigned id);
uint64_t plxd_flow_due(const plxd_flow_t *f, unsigned id, bool pub);
bool plxd_flow_send(plxd_flow_t *f, unsigned id, uint8_t *buf, size_t size, uint64_t now);
enum plxd_ingress plxd_flow_input(plxd_flow_t *f, unsigned *src, uint8_t *buf, size_t size,
                                  uint64_t now, bool admitted);

#endif
