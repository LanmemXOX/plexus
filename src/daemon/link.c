/* 2026-12-30 | v0.7 | static endpoint configuration and UDP transport. */
#define _GNU_SOURCE
#include "link.h"
#include "wire.h"
#include "lib/internal.h"
#include <arpa/inet.h>
#include <errno.h>
#include <ifaddrs.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static uint64_t plxd_number(const char *s, uint64_t max)
{
    char *end = NULL;
    uint64_t n;

    errno = 0;
    n = strtoull(s, &end, 0);
    return errno || *s == '-' || *end || n > max ? 0u : n;
}

static bool plxd_mac(const char *s, uint8_t mac[6])
{
    unsigned i;
    char *end = NULL;
    bool ok = false;

    if (strlen(s) != 17u || strspn(s, "abcdefABCDEF0123456789:") != 17u) {
        goto out;
    }
    for (i = 0; i < 6u; i++) {
        mac[i] = (uint8_t)strtoul(s, &end, 16);
        if (end != s + 2 || (i != 5u && *end != ':')) {
            goto out;
        }
        if (i < 5u) {
            s += 3;
        }
    }
    ok = !(mac[0] & 1u) && memcmp(mac, (uint8_t[6]){0}, 6) != 0;
out:
    return ok;
}

static bool plxd_line(plxd_config_t *cfg, char **v, unsigned n)
{
    unsigned id, i, owner;
    uint64_t a, b;
    plxd_address_t *addr;
    bool local, ok = false;

    if (n < 2u) {
        goto out;
    }
    local = strcmp(v[0], "node") == 0;
    id = plxd_number(v[1], PLXD_IDS);
    if ((local || !strcmp(v[0], "peer")) && (n == 4u || (!local && n == 5u))) {
        if (!id || (cfg->nodes & PLXD_BIT(id)) || (local && cfg->local)) {
            goto out;
        }
        addr = &cfg->addr[id];
        addr->udp.sin_family = AF_INET;
        addr->udp.sin_port = htons(plxd_number(v[3], 65535u));
        if (!addr->udp.sin_port || inet_pton(AF_INET, v[2], &addr->udp.sin_addr) != 1 ||
            !addr->udp.sin_addr.s_addr || ntohl(addr->udp.sin_addr.s_addr) >= 0xe0000000u) {
            goto out;
        }
        PLXD_EACH(i) {
            if ((cfg->nodes & PLXD_BIT(i)) && cfg->addr[i].udp.sin_port == addr->udp.sin_port &&
                cfg->addr[i].udp.sin_addr.s_addr == addr->udp.sin_addr.s_addr) {
                goto out;
            }
        }
        if (n == 5u) {
            addr->has_mac = plxd_mac(v[4], addr->mac);
            if (!addr->has_mac) {
                goto out;
            }
        }
        cfg->nodes |= PLXD_BIT(id);
        if (local) {
            cfg->local = id;
        } else {
            cfg->candidates |= PLXD_BIT(id);
        }
        ok = true;
    } else if (!strcmp(v[0], "domain") && n == 3u && !cfg->domains) {
        cfg->leader = id;
        cfg->domains = plxd_number(v[2], UINT64_MAX);
        ok = cfg->domains && (id || !strcmp(v[1], "peer"));
    } else if (!strcmp(v[0], "export") && n == 3u && id &&
               cfg->rule_count < PLXD_IDS && strlen(v[2]) <= PLX_MAX_TOPIC) {
        plxd_route_t *rule = &cfg->rules[cfg->rule_count++];
        rule->owner = id;
        memcpy(rule->name, v[2], strlen(v[2]) + 1u);
        ok = true;
    } else if (!strcmp(v[0], "demand") && n == 3u && !cfg->demand) {
        cfg->export_limit = (unsigned)plxd_number(v[1], PLXD_META_COUNT);
        cfg->import_limit = (unsigned)plxd_number(v[2], PLXD_META_COUNT);
        cfg->demand = true;
        ok = (cfg->export_limit || !strcmp(v[1], "0")) && (cfg->import_limit || !strcmp(v[2], "0"));
    } else if (!strcmp(v[0], "capacity") && n == 2u && !cfg->capacity) {
        cfg->capacity = (unsigned)plxd_number(v[1], PLXD_ROUTES);
        ok = cfg->capacity != 0u;
    } else if (!strcmp(v[0], "reclaim") && n == 2u && !cfg->reclaim_us) {
        cfg->reclaim_us = 1000u * plxd_number(v[1], 3600000u);
        ok = cfg->reclaim_us != 0u;
    } else if (!strcmp(v[0], "topic") && n == 4u) {
        id = (unsigned)plxd_number(v[1], PLXD_ROUTES);
        if (!id || cfg->routes[id].owner) {
            goto out;
        }
        owner = plxd_number(v[2], PLXD_IDS);
        if (!owner || !plx_internal_valid_topic(v[3], NULL)) {
            goto out;
        }
        for (i = 1u; i <= PLXD_ROUTES; i++) {
            if (!strcmp(v[3], cfg->routes[i].name)) {
                goto out;
            }
        }
        cfg->routes[id].owner = owner;
        memcpy(cfg->routes[id].name, v[3], strlen(v[3]) + 1u);
        plxd_add(&cfg->topics, id);
        ok = true;
    } else if (!strcmp(v[0], "timer") && n == 3u && !cfg->tick_us) {
        a = plxd_number(v[1], 10000u);
        b = plxd_number(v[2], 60000u);
        cfg->tick_us = a * 1000u;
        cfg->lease_us = b * 1000u;
        ok = a >= 10u && b >= 3u * a;
    } else if (!strcmp(v[0], "sync") && n == 3u && !cfg->sync_us) {
        cfg->sync_us = plxd_number(v[1], 1000000u);
        cfg->refresh_us = 1000u * plxd_number(v[2], 60000u);
        ok = cfg->sync_us >= 10u && cfg->refresh_us >= cfg->sync_us;
    } else if (!strcmp(v[0], "mesh") && n == 2u && !cfg->mesh &&
               (!strcmp(v[1], "observe") || !strcmp(v[1], "auto"))) {
        cfg->mesh = !strcmp(v[1], "auto") ? PLXD_MESH_AUTO : PLXD_MESH_OBSERVE;
        ok = true;
    } else if (!strcmp(v[0], "member") && n == 2u && id && !(cfg->nodes & PLXD_BIT(id))) {
        cfg->nodes |= PLXD_BIT(id);
        ok = true;
    } else if (!strcmp(v[0], "backup") && n == 4u && id) {
        a = plxd_number(v[2], PLXD_IDS);
        b = plxd_number(v[3], PLXD_IDS);
        if (a && b && id != a && id != b && a != b && !cfg->via[id][a]) {
            cfg->via[id][a] = cfg->via[a][id] = (uint8_t)b;
            ok = true;
        }
    } else if (!strcmp(v[0], "bandwidth") && n == 3u && id && !cfg->kbps[id]) {
        cfg->kbps[id] = (uint32_t)plxd_number(v[2], 1000000000u);
        ok = cfg->kbps[id] != 0u;
    } else if (!strcmp(v[0], "policy") && n == 5u && cfg->policy_count < PLXD_IDS &&
               strlen(v[1]) <= PLX_MAX_TOPIC) {
        plxd_policy_t *policy = &cfg->policies[cfg->policy_count++];
        policy->priority = (unsigned)plxd_number(v[2], 255u);
        a = plxd_number(v[3], 100000u);
        b = plxd_number(v[4], 60000u);
        if ((!policy->priority && strcmp(v[2], "0")) || (!a && strcmp(v[3], "0")) ||
            (!b && strcmp(v[4], "0"))) {
            goto out;
        }
        memcpy(policy->name, v[1], strlen(v[1]) + 1u);
        policy->interval = a ? 1000000u / a : 0u;
        policy->max_age = b * 1000u;
        ok = true;
    } else if (!strcmp(v[0], "aggregate") && n == 3u && !strcmp(v[1], "window") && !cfg->window_us) {
        cfg->window_us = plxd_number(v[2], 1000000u);
        ok = cfg->window_us != 0u;
    } else if (!strcmp(v[0], "aggregate") && n == 2u &&
               !strcmp(v[1], "compact") && !cfg->compact) {
        ok = cfg->compact = true;
    } else if (!strcmp(v[0], "device") && n == 2u && !cfg->device[0] &&
               !cfg->dpdk[0] && strlen(v[1]) < sizeof(cfg->device)) {
        memcpy(cfg->device, v[1], strlen(v[1]) + 1u);
        ok = true;
    } else if (!strcmp(v[0], "dpdk") && n == 3u && !cfg->device[0] &&
               !cfg->dpdk[0] && strlen(v[2]) < sizeof(cfg->dpdk)) {
        cfg->cpu = plxd_number(v[1], 4095u);
        memcpy(cfg->dpdk, v[2], strlen(v[2]) + 1u);
        ok = cfg->cpu || !strcmp(v[1], "0");
    }
out:
    return ok;
}

/* Export rules form an unordered set. Canonicalize before hashing. */
static int plxd_compare_rules(const void *a, const void *b)
{
    const plxd_route_t *x = a, *y = b;

    return x->owner == y->owner ? strcmp(x->name, y->name) :
           x->owner < y->owner ? -1 : 1;
}

static bool plxd_switch(const char *text, bool *value)
{
    if (!strcmp(text, "on")) {
        *value = true;
    } else if (!strcmp(text, "off")) {
        *value = false;
    } else {
        return false;
    }
    return true;
}

/* Linux can bind an address assigned to another interface. Reject this
 * combination so a typo cannot silently select an unusable experiment port. */
static bool plxd_device_address(const plxd_config_t *cfg)
{
    struct ifaddrs *list = NULL;
    if (getifaddrs(&list) != 0) {
        perror("plexusd: getifaddrs");
        return false;
    }
    bool found = false;
    for (struct ifaddrs *p = list; p; p = p->ifa_next) {
        if (p->ifa_addr && p->ifa_addr->sa_family == AF_INET &&
            !strcmp(p->ifa_name, cfg->device) &&
            ((struct sockaddr_in *)p->ifa_addr)->sin_addr.s_addr ==
            cfg->addr[cfg->local].udp.sin_addr.s_addr) {
            found = true;
            break;
        }
    }
    freeifaddrs(list);
    if (!found) {
        fprintf(stderr, "plexusd: device %s does not have the configured node IPv4 address\n",
                cfg->device);
    }
    return found;
}

/* Static topic IDs occupy fixed slots on every node. A mismatch in
 * ownership or catalog fails the handshake instead of reinterpreting IDs. */
bool plxd_parse_config(plxd_config_t *cfg, const char *file, bool legacy)
{
    FILE *f = fopen(file, "r");
    char *line = NULL, *v[6], *save, *tok;
    size_t capacity = 0u;
    ssize_t length;
    unsigned n, i, j, via, lineno = 0u;
    bool ok = false, network_seen = false, quiet_seen = false;

    if (f == NULL) {
        perror(file);
        goto out;
    }
    memset(cfg, 0, sizeof(*cfg));
    cfg->enabled = legacy;
    while ((length = getline(&line, &capacity, f)) >= 0) {
        lineno++;
        if (length >= 511 || memchr(line, 0, (size_t)length)) {
            goto out;
        }
        line[strcspn(line, "#")] = 0;
        n = 0u;
        for (tok = strtok_r(line, " \t\r\n", &save); tok; tok = strtok_r(NULL, " \t\r\n", &save)) {
            if (n == 6u) {
                goto out;
            }
            v[n++] = tok;
        }
        if (!n) {
            continue;
        }
        if (n == 2u && !strcmp(v[0], "network")) {
            if (network_seen || !plxd_switch(v[1], &cfg->enabled)) {
                goto out;
            }
            network_seen = true;
        } else if (n == 2u && !strcmp(v[0], "quiet")) {
            if (quiet_seen || !plxd_switch(v[1], &cfg->quiet)) {
                goto out;
            }
            quiet_seen = true;
        } else if (n == 2u && !strcmp(v[0], "notify-coalesce")) {
            if (cfg->notify_threshold || !(cfg->notify_threshold = plxd_number(v[1], PLX_SHM_MAX_CONNECTIONS))) {
                goto out;
            }
        } else if (n == 2u && !strcmp(v[0], "client-topics")) {
            if (cfg->client_topics || !(cfg->client_topics = plxd_number(v[1], PLXD_META_COUNT))) {
                goto out;
            }
        } else if (n == 2u && !strcmp(v[0], "client-bytes")) {
            if (cfg->client_bytes || !(cfg->client_bytes = plxd_number(v[1], UINT64_MAX))) {
                goto out;
            }
        } else if (n == 2u && !strcmp(v[0], "arena-bytes")) {
            if (cfg->arena_bytes || !(cfg->arena_bytes = plxd_number(v[1], UINT64_MAX))) {
                goto out;
            }
        } else if (!plxd_line(cfg, v, n)) {
            goto out;
        }
    }
    if (!feof(f) || ferror(f)) {
        goto out;
    }
    if (!legacy && !network_seen) {
        fprintf(stderr, "plexusd: --config requires network on or network off\n");
        goto out;
    }
    if (!cfg->enabled) {
        /* Keep the same interface and topology lines on an offline host. */
        ok = true;
        goto out;
    }
    if (!cfg->local || (cfg->device[0] && !plxd_device_address(cfg))) {
        goto out;
    }
    if (!cfg->leader) {
        /* Peer admission compares one domain and the same ownership rules.
         * Neither the neighbor addresses nor a roster define the domain. */
        if (!cfg->domains || (cfg->domains & (cfg->domains - 1u)) ||
            cfg->mesh != PLXD_MESH_AUTO || (cfg->dpdk[0] && !cfg->candidates)) {
            goto out;
        }
        cfg->nodes = UINT64_MAX;
    } else if (!(cfg->nodes & PLXD_BIT(cfg->leader)) || !cfg->candidates) {
        goto out;
    }
    if ((cfg->window_us && !cfg->sync_us) || (cfg->sync_us && !plxd_any(&cfg->topics) && !cfg->rule_count) ||
        (cfg->mesh != PLXD_MESH_AUTO && cfg->nodes != (cfg->candidates | PLXD_BIT(cfg->local))) ||
        (cfg->local == cfg->leader && (cfg->domains & (cfg->domains - 1u)))) {
        goto out;
    }
    if (cfg->demand && (cfg->leader || cfg->capacity || cfg->reclaim_us || !cfg->sync_us ||
                        plxd_any(&cfg->topics) || cfg->policy_count || cfg->window_us || cfg->compact)) {
        goto out;
    }
    if (!cfg->capacity) {
        cfg->capacity = 64u;
    }
    cfg->pages = PAGE(cfg->capacity) + 1u;
    if (!cfg->tick_us) {
        cfg->tick_us = 100000u;
        cfg->lease_us = 600000u;
    }
    cfg->catalog = (cfg->nodes * UINT64_C(1099511628211)) ^ cfg->leader;
    if (!cfg->leader) {
        cfg->catalog ^= UINT64_C(0xef39b8225888f34d) ^ cfg->domains;
    }
    if (cfg->demand) {
        /* 定长 BIND 需要双方识别相同的规格编码。各节点配额仍独立。 */
        cfg->catalog ^= UINT64_C(0xb12c19aedaa83193);
    }
    if (cfg->capacity != 64u || cfg->reclaim_us) {
        cfg->catalog ^= UINT64_C(0xcc9d2fb367861700) + cfg->capacity + (cfg->reclaim_us ? 256u : 0u);
    }
    if (cfg->compact) {
        cfg->catalog ^= UINT64_C(0xb1369e7107122a03);
    }
    if (cfg->mesh) {
        cfg->catalog ^= UINT64_C(0x9cbbb79ef75f4052) + cfg->mesh;
    }
    PLXD_EACH(i) {
        if (cfg->kbps[i] && !(cfg->candidates & PLXD_BIT(i))) {
            goto out;
        }
        /* Backup paths are symmetric and cluster-wide. Local egress rates
         * may differ on the two ends of the same physical link. */
        for (j = i + 1u; j <= PLXD_IDS; j++) {
            via = cfg->via[i][j];
            if (via) {
                if (cfg->mesh || !(cfg->nodes & PLXD_BIT(i)) || !(cfg->nodes & PLXD_BIT(j)) ||
                    !(cfg->nodes & PLXD_BIT(via))) {
                    goto out;
                }
                cfg->catalog = cfg->catalog * UINT64_C(1099511628211) +
                               ((uint64_t)i << 16u) + (j << 8u) + via;
            }
        }
        if (cfg->dpdk[0] && (cfg->candidates & PLXD_BIT(i)) && !cfg->addr[i].has_mac) {
            goto out;
        }
    }
    for (i = 1u; i <= PLXD_ROUTES; i++) {
        if (cfg->routes[i].owner) {
            if (i > cfg->capacity || !(cfg->nodes & PLXD_BIT(cfg->routes[i].owner))) {
                goto out;
            }
            cfg->catalog ^= plx_internal_topic_hash(cfg->routes[i].name);
            cfg->catalog = cfg->catalog * UINT64_C(1099511628211) + i * 128u + cfg->routes[i].owner;
        }
    }
    qsort(cfg->rules, cfg->rule_count, sizeof(cfg->rules[0]), plxd_compare_rules);
    for (i = 0u; i < cfg->rule_count; i++) {
        const plxd_route_t *rule = &cfg->rules[i];
        if (!(cfg->nodes & PLXD_BIT(rule->owner))) {
            goto out;
        }
        cfg->catalog ^= plx_internal_topic_hash(rule->name);
        cfg->catalog = cfg->catalog * UINT64_C(1099511628211) + rule->owner;
    }
    ok = true;
out:
    free(line);
    if (f != NULL) {
        (void)fclose(f);
        if (!ok) {
            fprintf(stderr, "plexusd: invalid startup config %s near line %u\n", file, lineno);
        }
    }
    return ok;
}

bool plxd_link_open(plxd_link_t *link, const plxd_config_t *cfg)
{
    const struct sockaddr_in *address = &cfg->addr[cfg->local].udp;
    bool ok = false;

    link->cfg = cfg;
    link->fd = -1;
    if (cfg->dpdk[0]) {
#ifdef PLX_DPDK
        ok = plxd_pmd_open(link);
#else
        fprintf(stderr, "plexusd: dpdk requires make dpdk\n");
#endif
        goto out;
    }
    link->fd = socket(AF_INET, SOCK_DGRAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
    if (link->fd < 0 ||
        (cfg->device[0] && setsockopt(link->fd, SOL_SOCKET, SO_BINDTODEVICE, cfg->device,
                                      strlen(cfg->device) + 1u) < 0) ||
        bind(link->fd, (const struct sockaddr *)address, sizeof(*address)) < 0) {
        perror("plexusd: UDP bind");
        goto out;
    }
    if (cfg->demand) {
        int bytes = 4 << 20;
        (void)setsockopt(link->fd, SOL_SOCKET, SO_RCVBUF, &bytes, sizeof(bytes));
    }
    ok = true;
out:
    return ok;
}

void plxd_link_close(plxd_link_t *link)
{
#ifdef PLX_DPDK
    if (link->pmd != NULL) {
        plxd_pmd_close(link);
    }
#endif
    if (link->fd >= 0) {
        (void)close(link->fd);
    }
}

bool plxd_link_send(plxd_link_t *link, unsigned dst, const uint8_t *bytes, size_t size)
{
    const struct sockaddr_in *addr = link->dynamic & PLXD_BIT(dst) ?
                                     &link->learned[dst] : &link->cfg->addr[dst].udp;
    bool sent;

#ifdef PLX_DPDK
    if (link->pmd != NULL) {
        sent = plxd_pmd_send(link, dst, bytes, size);
    } else
#endif
    {
        sent = sendto(link->fd, bytes, size, 0, (const struct sockaddr *)addr, sizeof(*addr)) == (ssize_t)size;
    }
    if (sent && link->cfg->demand && size >= HEADER) {
        plxd_egress_t *out = &link->egress[dst];
        out->frames++;
        out->bytes += size + 28u;
        if (bytes[5] != SAMPLE && bytes[5] != COMMAND) {
            out->control++;
            out->control_bytes += size + 28u;
        }
    }
    return sent;
}

int plxd_link_recv(plxd_link_t *link, unsigned *src, uint8_t *bytes)
{
    struct sockaddr_in sender = {0};
    socklen_t len = sizeof(sender);
    const struct sockaddr_in *addr;
    unsigned i;
    ssize_t n;
    int result = -1;

#ifdef PLX_DPDK
    if (link->pmd != NULL) {
        result = plxd_pmd_recv(link, src, bytes);
        goto out;
    }
#endif
    n = recvfrom(link->fd, bytes, PLXD_MTU, MSG_TRUNC, (struct sockaddr *)&sender, &len);
    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)) {
        result = 0;
        goto out;
    } else if (n > 0 && n <= PLXD_MTU) {
        PLXD_EACH(i) {
            addr = link->dynamic & PLXD_BIT(i) ? &link->learned[i] : &link->cfg->addr[i].udp;
            if (i != link->cfg->local && sender.sin_port == addr->sin_port &&
                sender.sin_addr.s_addr == addr->sin_addr.s_addr) {
                *src = i;
                result = (int)n;
                break;
            }
        }
        /* An unknown endpoint can only introduce itself with a direct probe.
         * The flow layer validates the header and catalog before learning it. */
        if (result < 0 && !link->cfg->leader && sender.sin_port) {
            link->sender = sender;
            *src = 0u;
            result = (int)n;
        }
    }
out:
    return result;
}
