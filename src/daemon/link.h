/* Bounded neighbor-to-neighbor IPv4 datagrams. */
#ifndef PLXD_LINK_H_
#define PLXD_LINK_H_
#include "plexus/plexus.h"
#include <net/if.h>
#include <netinet/in.h>
#include <stdbool.h>

#define PLXD_IDS 64u
#define PLXD_MTU 1172u
#define PLXD_BIT(id) (UINT64_C(1) << ((id) - 1u))
#define PLXD_EACH(i) for ((i) = 1u; (i) <= PLXD_IDS; (i)++)

/* Peer IDs and route IDs are separate namespaces. One filter page fits
 * even a full 64-entry receipt in a single datagram. Route zero is invalid. */
#define PLXD_ROUTES 255u
#define PLXD_PAGES 4u
#define PAGE(id) (((id) - 1u) / 64u)
#define SLOT(id) (UINT64_C(1) << (((id) - 1u) % 64u))
#define EACH_PAGE_ROUTE(i, page) for ((i) = 64u * (page) + 1u; \
    (i) <= 64u * ((page) + 1u) && (i) <= PLXD_ROUTES; (i)++)
#define EACH_ROUTE(i, cfg) for ((i) = 1u; (i) <= (cfg)->capacity; (i)++)

typedef struct plxd_map_s {
    uint64_t page[PLXD_PAGES];
} plxd_map_t;

static inline bool plxd_has(const plxd_map_t *m, unsigned id)
{
    return (m->page[PAGE(id)] & SLOT(id)) != 0u;
}

static inline bool plxd_any(const plxd_map_t *m)
{
    return m->page[0] || m->page[1] || m->page[2] || m->page[3];
}

static inline void plxd_add(plxd_map_t *m, unsigned id)
{
    m->page[PAGE(id)] |= SLOT(id);
}

static inline void plxd_remove(plxd_map_t *m, unsigned id)
{
    m->page[PAGE(id)] &= ~SLOT(id);
}

enum plxd_mesh_mode { PLXD_MESH_OFF, PLXD_MESH_OBSERVE, PLXD_MESH_AUTO };

typedef struct plxd_address_s {
    struct sockaddr_in udp;
    uint8_t mac[6];
    bool has_mac;
} plxd_address_t;

typedef struct plxd_route_s {
    char name[PLX_MAX_TOPIC + 1u];
    unsigned owner;
} plxd_route_t;

typedef struct plxd_policy_s {
    char name[PLX_MAX_TOPIC + 1u];
    unsigned priority;
    uint64_t interval, max_age;
} plxd_policy_t;

typedef struct plxd_config_s {
    bool enabled, quiet;
    uint64_t arena_bytes, client_bytes;
    unsigned client_topics, notify_threshold;
    unsigned local, leader, cpu;
    unsigned capacity, pages;
    bool demand;
    unsigned export_limit, import_limit;
    uint64_t domains, nodes, catalog, reclaim_us;
    plxd_map_t topics;
    uint64_t tick_us, lease_us, sync_us, refresh_us;
    bool compact;
    uint64_t window_us;
    unsigned policy_count;
    plxd_policy_t policies[PLXD_IDS];
    enum plxd_mesh_mode mesh;
    uint64_t candidates;
    uint8_t via[PLXD_IDS + 1u][PLXD_IDS + 1u];
    uint32_t kbps[PLXD_IDS + 1u];
    char device[IF_NAMESIZE];
    char dpdk[256];
    plxd_address_t addr[PLXD_IDS + 1u];
    plxd_route_t routes[PLXD_ROUTES + 1u];
    unsigned rule_count;
    plxd_route_t rules[PLXD_IDS]; /* owner and export pattern, fixed at startup */
} plxd_config_t;

typedef struct plxd_egress_s {
    uint64_t frames, bytes, control, control_bytes;
} plxd_egress_t;

typedef struct plxd_link_s {
    plxd_egress_t egress[PLXD_IDS + 1u];
    const plxd_config_t *cfg;
    struct sockaddr_in sender, learned[PLXD_IDS + 1u];
    uint64_t dynamic, expires[PLXD_IDS + 1u];
    int fd;
    void *pmd;
} plxd_link_t;

/* Configuration, UDP and optional user-space PMD transport. */
bool plxd_parse_config(plxd_config_t *cfg, const char *file, bool legacy);
bool plxd_link_open(plxd_link_t *link, const plxd_config_t *cfg);
void plxd_link_close(plxd_link_t *link);
bool plxd_link_send(plxd_link_t *link, unsigned dst, const uint8_t *bytes, size_t size);
/* Positive length on success, zero if idle, -1 if invalid/error. */
int plxd_link_recv(plxd_link_t *link, unsigned *src, uint8_t *bytes);
#ifdef PLX_DPDK
bool plxd_pmd_open(plxd_link_t *link);
void plxd_pmd_close(plxd_link_t *link);
bool plxd_pmd_send(plxd_link_t *link, unsigned dst, const uint8_t *bytes, size_t size);
int plxd_pmd_recv(plxd_link_t *link, unsigned *src, uint8_t *bytes);
#endif
#endif
