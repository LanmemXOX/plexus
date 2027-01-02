/* Internal worker state shared by the two routing modes. */
#ifndef PLXD_NET_PRIVATE_H_
#define PLXD_NET_PRIVATE_H_
#include "flow.h"
#include "lib/internal.h"
#include "network.h"
#include "wire.h"

#define FILTER_BYTES 24u
#define FILTER_PREFIX (FILTER_BYTES + 8u)
#define FILTER_MAX (FILTER_PREFIX + 64u * 8u + 8u)
#define PAGE_SHIFT 62u
#define REV_MASK ((UINT64_C(1) << PAGE_SHIFT) - 1u)
#define EACH_PAGE(n, page) for ((page) = 0u; (page) < (n)->cfg.pages; (page)++)
#define RECEIPT_ITEM 16u
_Static_assert(HEADER + FILTER_MAX <= PLXD_MTU, "route revisions fit");
_Static_assert(HEADER + FILTER_BYTES + 64u * RECEIPT_ITEM + 8u <= PLXD_MTU, "filter receipt fits");
#define ITEM 20u
#define MAX_SAMPLE (PLXD_MTU - HEADER - 8u - ITEM)
#define GRANT_BYTES (16u + PLXD_IDS * 8u)
#define BURST 64u
#define SELF(n) ((n)->cfg.local)
#define LEADER(n) ((n)->cfg.leader)
#define AUTHORITY(n) (SELF(n) == LEADER(n))
#define EACH_PEER(n,i) PLXD_EACH(i) if ((i) != SELF(n) && ((n)->cfg.nodes & PLXD_BIT(i)))

typedef struct plxd_filter_s {
    uint64_t filter_seq, filter_time, filter, revision;
    uint64_t deferred_seq, deferred_at, epoch, echoed;
    size_t deferred_len;
    uint8_t deferred[FILTER_MAX];
} plxd_filter_t;

typedef struct plxd_peer_s {
    uint64_t challenge, remote, boot;
    unsigned next_id;
    plxd_map_t send_mask;
    uint64_t hold, waiting[PLXD_ROUTES + 1u];
    uint64_t command[PLXD_ROUTES + 1u], deadline[PLXD_ROUTES + 1u];
    uint64_t resend[PLXD_ROUTES + 1u];
    plxd_map_t known, confirmed; /* remote IDs imported here, local IDs installed there */
    uint8_t local[PLXD_ROUTES + 1u];
    uint64_t hello, echo, last_seen, last_request, request, reply, granted;
    plxd_filter_t filters[PLXD_PAGES];
    uint64_t data_seq, retired[PLXD_ROUTES + 1u], set_floor[PLXD_ROUTES + 1u];
    uint64_t floor[PLXD_ROUTES + 1u], joined[PLXD_ROUTES + 1u];
    uint64_t offer_due[PLXD_ROUTES + 1u];
    unsigned offer_shift[PLXD_ROUTES + 1u];
    uint64_t sent[PLXD_ROUTES + 1u], sent_at[PLXD_ROUTES + 1u];
} plxd_peer_t;

typedef struct plxd_sample_s {
    uint64_t boot, version, applied, age_ns, confirmed;
} plxd_sample_t;

struct plxd_net_s {
    struct plxd_demand_s *demand;
    plxd_config_t cfg;
    bool quiet;
    /* Each published entry is immutable through its release RPC. The
     * control thread owns allocation, the worker owns the snapshot. */
    plxd_route_t directory[PLXD_ROUTES + 1u];
    _Atomic uint64_t published[PLXD_PAGES], idle[PLXD_ROUTES + 1u];
    uint64_t retired[PLXD_ROUTES + 1u], epoch[PLXD_PAGES], origin[PLXD_ROUTES + 1u];
    plxd_route_t routes[PLXD_ROUTES + 1u]; /* private worker snapshot */
    plxd_map_t loaded, exports, pending, local_filter;
    plx_shm_topic_t *mapped[PLXD_ROUTES + 1u];
    bool advertise;
    _Atomic bool load_pending;
    plxd_sets_t *sets;
    struct {
        uint64_t boot, id;
        int status;
    } accepted[PLXD_ROUTES + 1u];
    pthread_t thread;
    _Atomic bool stop, failed;
    int event;
    plxd_link_t link;
    plxd_flow_t flow;
    unsigned next_set, next_pub;
    plxd_policy_t policy[PLXD_ROUTES + 1u];
    uint64_t set_wait[PLXD_ROUTES + 1u], stale, held, late;
    plx_ctx_t *ctx;
    plxd_peer_t peers[PLXD_IDS + 1u];
    plxd_sample_t samples[PLXD_ROUTES + 1u];
    /* Private scratch for a single sampling tick, shared across destinations. */
    struct {
        plx_snapshot_t snap;
        int status;
        uint8_t bytes[MAX_SAMPLE];
    } batch[PLXD_ROUTES + 1u];
    uint64_t reads, reused, offers;
    uint64_t boot, seq, now, domain, members, visible;
    uint64_t boots[PLXD_IDS + 1u];
    uint64_t revision, discovered, joins[PLXD_ROUTES + 1u];
    uint64_t discovery_due[PLXD_ROUTES + 1u], load_due[PLXD_ROUTES + 1u];
    uint64_t filter_retry, retry_due[PLXD_ROUTES + 1u];
    uint64_t tx, rx, invalid, errors, expired, denied, drops, duplicates;
    uint64_t packets, bytes, items, skipped, applied, oversize, unconfirmed;
};

bool plxd_allowed(const plxd_net_t *n, unsigned id);
bool plxd_owner(const plxd_config_t *cfg, const char *name, unsigned *owner);
bool plxd_send(plxd_net_t *n, unsigned id, uint8_t type, uint64_t dest,
               uint64_t seq, uint8_t *p, size_t body);

bool plxd_demand_open(plxd_net_t *n);
void plxd_demand_close(plxd_net_t *n);
void plxd_demand_clear(plxd_net_t *n, unsigned id);
int plxd_demand_plan(const plxd_net_t *n, const char *name, int *route, unsigned *owner,
                     unsigned index, uint64_t size);
void plxd_demand_register(plxd_net_t *n, const char *name, int route, uint64_t size,
                          plx_meta_t *first_write);
uint64_t plxd_demand_tick(plxd_net_t *n, bool sync);
void plxd_demand_report(plxd_net_t *n);
bool plxd_demand_input(plxd_net_t *n, unsigned peer, unsigned type, uint64_t seq,
                       const uint8_t *b, size_t len);
#endif
