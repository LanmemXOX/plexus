/* Confirmed messages are independent of the latest-value ring. */
#ifndef PLXD_SET_H_
#define PLXD_SET_H_

#include "lib/shm_protocol.h"
#include "link.h"

typedef struct plxd_sets_s plxd_sets_t;

typedef struct plxd_set_tx_s {
    uint64_t id, targets;
    uint64_t revisions[PLXD_IDS + 1u];
    uint32_t len;
    uint8_t data[PLX_SET_REMOTE_MAX];
} plxd_set_tx_t;

plxd_sets_t *plxd_sets_open(plx_meta_t *meta);
void plxd_sets_close(plxd_sets_t *sets);
void plxd_sets_leave(plxd_sets_t *sets, unsigned client);
bool plxd_sets_unbind(plxd_sets_t *sets, unsigned route, unsigned index);
void plxd_sets_bind(plxd_sets_t *sets, int route, uint32_t index);
/* The pattern slot and its concrete bindings have one unsubscribe ID. */
typedef int (*plxd_attach_fn)(void *state, unsigned client, unsigned index);
bool plxd_matches(const char *pattern, const char *name);
int plxd_sets_watch(plxd_sets_t *sets, unsigned client, const char *pattern,
                    const plxd_match_t *matches, unsigned count, uint64_t *slot);
void plxd_sets_expand(plxd_sets_t *sets, const plxd_match_t *match,
                      plxd_attach_fn attach, void *state);

/* SET_BEGIN is asynchronous. All other requests receive a control reply. */
bool plxd_sets_request(plxd_sets_t *sets, const plxd_set_request_t *r, unsigned client,
                       plxd_set_reply_t *reply, int route, const plx_set_slot_t *slot);

/* Demand mode uses a local metadata slot as a stable, boot-scoped ID.
 * Targets are owned by the worker and linked/unlinked under the SET lock. */
typedef struct plxd_target_s {
    struct plxd_target_s *next;
    unsigned peer;
    uint64_t epoch, revision;
} plxd_target_t;

typedef struct plxd_pattern_s {
    uint64_t serial;
    char name[PLX_MAX_TOPIC + 1u];
} plxd_pattern_t;

void plxd_sets_demand(plxd_sets_t *s);
void plxd_sets_target(plxd_sets_t *s, unsigned route, plxd_target_t *target, uint64_t revision);
unsigned plxd_sets_pending(plxd_sets_t *s, unsigned *routes, unsigned capacity, unsigned *cursor);
int plxd_sets_patterns(plxd_sets_t *s, plxd_pattern_t **patterns, unsigned *count, uint64_t *revision);
bool plxd_sets_wanted(plxd_sets_t *s, const char *name, uint64_t serial);

/* Network worker only. The worker never waits for a subscriber. */
void plxd_sets_configure(plxd_sets_t *sets, uint32_t discovery_ms);
void plxd_source_ready(plx_meta_t *meta);
void plxd_sets_discovered(plxd_sets_t *s, plxd_map_t mask);
uint64_t plxd_sets_barrier(plxd_sets_t *sets);
bool plxd_sets_changed(plxd_sets_t *sets);
plxd_map_t plxd_sets_interest(plxd_sets_t *sets, uint64_t *revision, uint64_t *joins);
void plxd_sets_confirm(plxd_sets_t *sets, unsigned route, uint64_t revision,
                       uint64_t boot, uint64_t floor);
bool plxd_sets_filter(plxd_sets_t *sets, unsigned peer, unsigned page, uint64_t filter, uint64_t revision);
int plxd_sets_fd(const plxd_sets_t *sets);
void plxd_sets_report(plxd_sets_t *sets);
plxd_map_t plxd_sets_fresh(plxd_sets_t *sets);
plxd_map_t plxd_sets_active(const plxd_sets_t *sets);
bool plxd_sets_send(plxd_sets_t *sets, unsigned route, plxd_set_tx_t *tx);
bool plxd_sets_ack(plxd_sets_t *sets, unsigned route, unsigned peer, uint64_t id,
                   uint64_t revision, int status);
int plxd_sets_take(plxd_sets_t *sets, unsigned route, uint64_t revision,
                   const uint8_t *data, size_t len);

#endif /* PLXD_SET_H_ */
