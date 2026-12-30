/* 2026-12-30 | v0.6 | UDP control plane with a single network worker. */
#define _GNU_SOURCE
#include "lib/internal.h"
#include "link.h"
#include "network.h"

#include <errno.h>
#include <inttypes.h>
#include <poll.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/eventfd.h>
#include <sys/random.h>
#include <time.h>
#include <unistd.h>

#define HEADER 52u
#define GRANT_BYTES (16u + PLXD_IDS * 8u)
#define BURST 64u
#define SELF(n) ((n)->cfg.local)
#define LEADER(n) ((n)->cfg.leader)
#define AUTHORITY(n) (SELF(n) == LEADER(n))
#define EACH_PEER(n,i) PLXD_EACH(i) if ((i) != SELF(n) && ((n)->cfg.nodes & PLXD_BIT(i)))

enum plxd_type { HELLO = 1, WELCOME, ADMIT, GRANT };

typedef struct plxd_peer_s {
    uint64_t challenge, remote, boot;
    uint64_t hello, echo, last_seen, last_request, request, reply, granted;
} plxd_peer_t;

struct plxd_net_s {
    plxd_config_t cfg;
    pthread_t thread;
    _Atomic bool stop, failed;
    int event;
    plxd_link_t link;
    plxd_peer_t peers[PLXD_IDS + 1u];
    uint64_t boot, seq, now, domain, members, visible;
    uint64_t boots[PLXD_IDS + 1u];
    uint64_t tx, rx, invalid, errors, expired, denied;
};

static uint64_t plxd_us(void)
{
    struct timespec t;
    uint64_t us = 0u;
    int rv = clock_gettime(CLOCK_MONOTONIC, &t);

    if (rv == 0) {
        us = (uint64_t)t.tv_sec * 1000000u + (uint64_t)t.tv_nsec / 1000u;
    }
    return us;
}

/* Explicit little-endian wire values; no C padding or unaligned loads. */
static void put(uint8_t *p, uint64_t v, unsigned bytes)
{
    unsigned i;
    for (i = 0u; i < bytes; i++) {
        p[i] = (uint8_t)(v >> (8u * i));
    }
}

static uint64_t get(const uint8_t *p, unsigned bytes)
{
    uint64_t v = 0u;
    unsigned i;
    for (i = 0u; i < bytes; i++) {
        v |= (uint64_t)p[i] << (8u * i);
    }
    return v;
}

static bool plxd_send(plxd_net_t *n, unsigned id, uint8_t type, uint64_t dest,
                      uint64_t seq, uint8_t *p, size_t body)
{
    bool sent;
    memcpy(p, "PLX1", 4u);
    p[4] = 1u;
    p[5] = type;
    put(p + 6, 0u, 2u);
    put(p + 8, body, 2u);
    p[10] = SELF(n);
    p[11] = id;
    put(p + 12, n->cfg.catalog, 8u);
    put(p + 20, n->peers[id].challenge, 8u);
    put(p + 28, dest, 8u);
    put(p + 36, seq, 8u);
    put(p + 44, n->boot, 8u);
    sent = plxd_link_send(&n->link, id, p, HEADER + body);
    if (sent) {
        n->tx++;
    } else {
        n->errors++;
    }
    return sent;
}

static bool plxd_allowed(const plxd_net_t *n, unsigned id)
{
    const plxd_peer_t *p = &n->peers[id];
    return n->domain && p->last_seen && (n->members & PLXD_BIT(id)) && n->boots[id] == p->boot;
}

/* A follower loses the whole admission view on leader timeout. Peer-to-peer
 * traffic can never prolong an authority lease. */
static void plxd_revoke(plxd_net_t *n, unsigned id)
{
    n->peers[id].granted = 0u;
    if (AUTHORITY(n)) {
        n->members &= ~PLXD_BIT(id);
        n->boots[id] = 0u;
    } else if (id == LEADER(n)) {
        n->members = 0u;
        n->domain = 0u;
        memset(n->boots, 0, sizeof(n->boots));
    }
}

static void plxd_expire(plxd_net_t *n)
{
    unsigned i;
    uint64_t lease = n->cfg.lease_us;
    plxd_peer_t *p;

    EACH_PEER(n, i) {
        p = &n->peers[i];
        if (p->last_seen && n->now - p->last_seen >= lease) {
            fprintf(stderr, "plexusd: partition peer=%u link=down\n", i);
            n->expired++;
            plxd_revoke(n, i);
            memset(p, 0, sizeof(*p));
            p->challenge = ++n->seq;
        } else if (p->granted && n->now - p->granted >= lease) {
            n->expired++;
            plxd_revoke(n, i);
        }
    }
}

static void plxd_heartbeat(plxd_net_t *n)
{
    unsigned i;
    uint8_t buf[PLXD_MTU];
    plxd_peer_t *p;

    EACH_PEER(n, i) {
        p = &n->peers[i];
        p->hello = ++n->seq;
        buf[HEADER] = 1u;
        buf[HEADER + 1u] = 1u;
        (void)plxd_send(n, i, HELLO, 0, p->hello, buf, 2u);
        if (!p->last_seen) {
            continue;
        }
        if (i == LEADER(n)) {
            p->request = ++n->seq;
            put(buf + HEADER, n->cfg.domains, 8u);
            (void)plxd_send(n, i, ADMIT, p->remote, p->request, buf, 8u);
        }
    }
}

/* Only the configured authority decides. Send a complete view, including
 * boot IDs, so a restarting third node cannot inherit its predecessor's grant. */
static void plxd_admit(plxd_net_t *n, unsigned id, uint64_t seq, uint64_t mask)
{
    plxd_peer_t *p = &n->peers[id];
    uint8_t buf[PLXD_MTU];
    unsigned i;
    uint64_t domain = n->cfg.domains & mask;

    p->last_request = seq;
    if (domain) {
        p->granted = n->now;
        n->members |= PLXD_BIT(id);
        n->boots[id] = p->boot;
    } else {
        n->denied++;
        plxd_revoke(n, id);
    }
    put(buf + HEADER, domain, 8u);
    put(buf + HEADER + 8u, domain ? n->members : 0u, 8u);
    PLXD_EACH(i) {
        put(buf + HEADER + 8u + 8u * i, domain ? n->boots[i] : 0u, 8u);
    }
    (void)plxd_send(n, id, GRANT, p->remote, seq, buf, GRANT_BYTES);
}

static bool plxd_accept_view(plxd_net_t *n, uint64_t seq, const uint8_t *body)
{
    plxd_peer_t *leader = &n->peers[LEADER(n)];
    uint64_t domain = get(body, 8u), members = get(body + 8u, 8u);
    uint64_t boots[PLXD_IDS + 1u] = {0};
    unsigned i;
    bool ok = false;

    if (!leader->request || seq != leader->request || seq <= leader->reply) {
        goto out;
    }
    leader->reply = seq;
    PLXD_EACH(i) {
        boots[i] = get(body + 8u + 8u * i, 8u);
        if (!!(members & PLXD_BIT(i)) != !!boots[i]) {
            goto reject;
        }
    }
    if (!(domain & n->cfg.domains) || (domain & (domain - 1u)) || (members & ~n->cfg.nodes) ||
        boots[SELF(n)] != n->boot || boots[LEADER(n)] != leader->boot) {
        goto reject;
    }
    n->members = members;
    n->domain = domain;
    memcpy(n->boots, boots, sizeof(boots));
    leader->granted = n->now;
    ok = true;
    goto out;
reject:
    n->denied++;
    plxd_revoke(n, LEADER(n));
out:
    return ok;
}

static bool plxd_dispatch(plxd_net_t *n, unsigned id, uint8_t *buf, size_t size)
{
    plxd_peer_t *p = &n->peers[id];
    uint8_t *b = buf + HEADER;
    uint64_t sender, dest, seq, boot;
    unsigned type;
    size_t len;
    bool ok = false;

    if (size < HEADER || memcmp(buf, "PLX1", 4u) || buf[4] != 1u || get(buf + 6, 2u) ||
        get(buf + 8, 2u) != size - HEADER || buf[10] != id || buf[11] != SELF(n) ||
        get(buf + 12, 8u) != n->cfg.catalog) {
        goto out;
    }
    type = buf[5];
    sender = get(buf + 20, 8u);
    dest = get(buf + 28, 8u);
    seq = get(buf + 36, 8u);
    boot = get(buf + 44, 8u);
    len = size - HEADER;
    if (!sender || !seq || !boot) {
        goto out;
    }
    if (type == HELLO && !dest && len == 2u && b[0] == 1u && b[1] >= 1u) {
        b[0] = 1u;
        ok = plxd_send(n, id, WELCOME, sender, seq, buf, 1u);
        goto out;
    }
    if (dest != p->challenge) {
        goto out;
    }
    if (type == WELCOME && len == 1u && b[0] == 1u && seq == p->hello && seq > p->echo) {
        if (p->remote != sender || p->boot != boot) {
            plxd_revoke(n, id);
            p->last_request = p->reply = p->request = 0u;
            p->remote = sender;
            p->boot = boot;
            fprintf(stderr, "plexusd: peer=%u link=up boot=%" PRIx64 "\n", id, boot);
        }
        p->echo = seq;
        p->last_seen = n->now;
        ok = true;
        goto out;
    }
    if (!p->last_seen || p->remote != sender || p->boot != boot) {
        goto out;
    }
    if (type == ADMIT && AUTHORITY(n) && len == 8u && seq > p->last_request) {
        plxd_admit(n, id, seq, get(b, 8u));
        ok = true;
    } else if (type == GRANT && id == LEADER(n) && len == GRANT_BYTES) {
        ok = plxd_accept_view(n, seq, b);
    }
out:
    return ok;
}

static void plxd_report(plxd_net_t *n)
{
    unsigned i;
    plxd_peer_t *p;

    fprintf(stderr, "plexusd: net node=%u domain=%" PRIx64 " members=%" PRIx64
            " tx=%" PRIu64 " rx=%" PRIu64 " invalid=%" PRIu64
            " denied=%" PRIu64 " expired=%" PRIu64 " errors=%" PRIu64 "\n",
            SELF(n), n->domain, n->members, n->tx, n->rx, n->invalid,
            n->denied, n->expired, n->errors);
    EACH_PEER(n, i) {
        p = &n->peers[i];
        fprintf(stderr, "plexusd: peer=%u up=%u allowed=%u echo_age_us=%" PRIu64 "\n",
                i, !!p->last_seen, plxd_allowed(n, i), p->last_seen ? n->now - p->last_seen : 0u);
    }
}

/* UDP sleeps until the earliest timer. */
static bool plxd_network_loop(plxd_net_t *n)
{
    uint8_t buf[PLXD_MTU];
    uint64_t tick = 0, report = 0, delay;
    struct pollfd fd = {n->link.fd, POLLIN, 0};
    struct timespec timeout;
    unsigned i, src;
    int len;
    bool ok = true;

    while (!atomic_load_explicit(&n->stop, memory_order_acquire)) {
        n->now = plxd_us();
        if (!n->now) {
            ok = false;
            break;
        }
        plxd_expire(n);
        for (i = 0u; i < BURST; i++) {
            len = plxd_link_recv(&n->link, &src, buf);
            if (!len) {
                break;
            }
            if (len < 0 || !plxd_dispatch(n, src, buf, (size_t)len)) {
                n->invalid++;
            } else {
                n->rx++;
            }
        }
        if (n->now >= tick) {
            plxd_heartbeat(n);
            tick = n->now + n->cfg.tick_us;
        }
        if (n->now >= report || n->members != n->visible) {
            n->visible = n->members;
            plxd_report(n);
            report = n->now + 1000000u;
        }
        if (fd.fd >= 0 && i < BURST) {
            delay = tick;
            n->now = plxd_us();
            delay = delay > n->now ? delay - n->now : 0u;
            if (delay > 50000u) {
                delay = 50000u;
            }
            timeout.tv_sec = 0;
            timeout.tv_nsec = (long)delay * 1000L;
            if (ppoll(&fd, 1, &timeout, NULL) < 0 && errno != EINTR) {
                ok = false;
                break;
            }
        }
    }
    plxd_report(n);
    return ok;
}

static void plxd_signal(plxd_net_t *n)
{
    int rv;
    do {
        rv = eventfd_write(n->event, 1);
    } while (rv < 0 && errno == EINTR);
}

static void *plxd_worker(void *arg)
{
    plxd_net_t *n = arg;
    unsigned i;
    bool ok = false;

    n->link.fd = -1;
    if (!plxd_link_open(&n->link, &n->cfg)) {
        goto out;
    }
    if (getrandom(&n->boot, sizeof(n->boot), 0) != sizeof(n->boot) || !n->boot) {
        goto out;
    }
    n->seq = n->boot >> 1u;
    EACH_PEER(n, i) {
        n->peers[i].challenge = ++n->seq;
    }
    if (AUTHORITY(n)) {
        n->boots[SELF(n)] = n->boot;
        n->members = PLXD_BIT(SELF(n));
        n->domain = n->cfg.domains;
    }
    plxd_signal(n);
    ok = plxd_network_loop(n);
out:
    if (!ok) {
        atomic_store(&n->failed, true);
        plxd_signal(n);
    }
    plxd_link_close(&n->link);
    return NULL;
}

plxd_net_t *plxd_net_start(const char *file)
{
    plxd_net_t *n = calloc(1u, sizeof(*n));

    if (n != NULL) {
        atomic_init(&n->stop, false);
        atomic_init(&n->failed, false);
        n->event = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
        if (n->event < 0 || !plxd_parse_config(&n->cfg, file) ||
            pthread_create(&n->thread, NULL, plxd_worker, n) != 0) {
            if (n->event >= 0) {
                (void)close(n->event);
            }
            free(n);
            n = NULL;
        }
    }
    return n;
}

int plxd_net_fd(const plxd_net_t *net)
{
    return net ? net->event : -1;
}

bool plxd_net_ready(plxd_net_t *net)
{
    eventfd_t value;
    int rv;
    do {
        rv = eventfd_read(net->event, &value);
    } while (rv < 0 && errno == EINTR);
    return rv == 0 && !atomic_load(&net->failed);
}

void plxd_net_stop(plxd_net_t *net)
{
    if (net != NULL) {
        atomic_store(&net->stop, true);
        (void)pthread_join(net->thread, NULL);
        (void)close(net->event);
        free(net);
    }
}
