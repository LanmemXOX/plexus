/* 2026-12-30 | v0.7 | daemon network worker lifecycle. */
#ifndef PLXD_NETWORK_H_
#define PLXD_NETWORK_H_
#include <stdbool.h>
#include <stdint.h>

typedef struct plxd_net_s plxd_net_t;

/* Parse a static cluster and start its worker. NULL indicates failure. */
plxd_net_t *plxd_net_start(const char *file);
/* Read-only topic ownership. 0 local, 1 export, 2 import. */
int plxd_net_role(const plxd_net_t *net, const char *topic);
/* Startup/failure notifications for the daemon control loop. */
int plxd_net_fd(const plxd_net_t *net);
bool plxd_net_ready(plxd_net_t *net);
/* Signal the worker and wait until all private mappings are released. */
void plxd_net_stop(plxd_net_t *net);
#endif
