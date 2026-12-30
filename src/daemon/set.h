/* Confirmed messages are independent of the latest-value ring. */
#ifndef PLXD_SET_H_
#define PLXD_SET_H_

#include "lib/shm_protocol.h"
#include "link.h"

typedef struct plxd_sets_s plxd_sets_t;

typedef struct plxd_set_tx_s {
    uint64_t id, targets;
    uint32_t len;
    uint8_t data[PLX_SET_REMOTE_MAX];
} plxd_set_tx_t;

plxd_sets_t *plxd_sets_open(plx_meta_t *meta);
void plxd_sets_close(plxd_sets_t *sets);
void plxd_sets_leave(plxd_sets_t *sets, unsigned client);
int plxd_sets_expire(plxd_sets_t *sets);
void plxd_sets_bind(plxd_sets_t *sets, unsigned route, uint32_t index);
/* A valid BEGIN transfers ownership of receipt to the queue. */
bool plxd_sets_request(plxd_sets_t *sets, const plxd_set_request_t *r, unsigned client,
                       int fd, int receipt, int route);

/* Network worker only. The worker never waits for a subscriber. */
void plxd_sets_filter(plxd_sets_t *sets, unsigned peer, uint64_t filter, bool offline);
int plxd_sets_fd(const plxd_sets_t *sets);
void plxd_sets_report(plxd_sets_t *sets);
uint64_t plxd_sets_fresh(plxd_sets_t *sets);
uint64_t plxd_sets_active(const plxd_sets_t *sets);
bool plxd_sets_send(plxd_sets_t *sets, unsigned route, plxd_set_tx_t *tx);
void plxd_sets_ack(plxd_sets_t *sets, unsigned route, unsigned peer, uint64_t id, int status);
int plxd_sets_take(plxd_sets_t *sets, unsigned route, const uint8_t *data, size_t len);

#endif /* PLXD_SET_H_ */
