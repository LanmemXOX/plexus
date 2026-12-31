/* One link-state database and shortest-path table per network worker. */
#ifndef PLXD_MESH_H_
#define PLXD_MESH_H_

#include "link.h"

typedef struct plxd_edge_s {
    uint32_t cost, kbps, penalty;
} plxd_edge_t;

typedef struct plxd_row_s {
    uint64_t boot, retired, seq, expires, mask;
    plxd_edge_t edge[PLXD_IDS + 1u];
} plxd_row_t;

typedef struct plxd_route_path_s {
    uint32_t cost, kbps;
    uint8_t next, hops, penalty;
} plxd_route_path_t;

typedef struct plxd_mesh_s {
    plxd_row_t rows[PLXD_IDS + 1u];
    plxd_route_path_t routes[PLXD_IDS + 1u];
    uint64_t changes, unique, duplicate, floods;
    bool dirty;
} plxd_mesh_t;

/* A direct edge is usable only after its own probe was echoed. */
void plxd_mesh_edge(plxd_mesh_t *m, const plxd_config_t *cfg, unsigned id,
                    bool live, uint64_t rtt, uint64_t jitter, unsigned penalty);
void plxd_mesh_tick(plxd_mesh_t *m, plxd_link_t *link, uint64_t boot, uint64_t now, bool quiet);
bool plxd_mesh_receive(plxd_mesh_t *m, plxd_link_t *link, unsigned src, uint8_t *buf,
                       size_t size, uint64_t now);

#endif
