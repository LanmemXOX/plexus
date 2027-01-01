/* 2026-12-30 | v0.7 | daemon network worker lifecycle. */
#ifndef PLXD_NETWORK_H_
#define PLXD_NETWORK_H_
#include "set.h"
#include <stdbool.h>
#include <stdint.h>

typedef struct plxd_net_s plxd_net_t;

/* Parse a static cluster and start its worker. NULL indicates failure. */
plxd_net_t *plxd_net_start(const char *file, plxd_sets_t *sets, bool quiet);
/* Signed topic ID: positive export, negative import, zero local. */
int plxd_net_plan(const plxd_net_t *net, const char *topic, int *route, unsigned *owner,
                  unsigned index, uint64_t *size, bool automatic);
void plxd_net_register(plxd_net_t *net, const char *topic, int route, unsigned owner, uint64_t size,
                       plx_meta_t *first_write);
/* The control thread serializes reference changes with the release RPC. */
void plxd_net_refs(plxd_net_t *net, int route, size_t count);
bool plxd_net_release(plxd_net_t *net, int route, unsigned index, uint64_t idle);
/* Startup/failure notifications for the daemon control loop. */
int plxd_net_fd(const plxd_net_t *net);
bool plxd_net_ready(plxd_net_t *net);
/* Signal the worker and wait until all private mappings are released. */
void plxd_net_stop(plxd_net_t *net);
#endif
