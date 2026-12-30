/* 2026-12-30 | v0.5 | static endpoint configuration and UDP transport. */
#define _GNU_SOURCE
#include "link.h"
#include "lib/internal.h"
#include <arpa/inet.h>
#include <errno.h>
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

static bool plxd_line(plxd_config_t *cfg, char **v, unsigned n)
{
    unsigned id, i;
    uint64_t a, b;
    plxd_address_t *addr;
    bool local, ok = false;

    if (n < 2u) {
        goto out;
    }
    local = strcmp(v[0], "node") == 0;
    id = plxd_number(v[1], PLXD_IDS);
    if ((local || !strcmp(v[0], "peer")) && n == 4u) {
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
        cfg->nodes |= PLXD_BIT(id);
        if (local) {
            cfg->local = id;
        }
        ok = true;
    } else if (!strcmp(v[0], "domain") && n == 3u && !cfg->leader) {
        cfg->leader = id;
        cfg->domains = plxd_number(v[2], UINT64_MAX);
        ok = id && cfg->domains;
    } else if (!strcmp(v[0], "timer") && n == 3u && !cfg->tick_us) {
        a = plxd_number(v[1], 10000u);
        b = plxd_number(v[2], 60000u);
        cfg->tick_us = a * 1000u;
        cfg->lease_us = b * 1000u;
        ok = a >= 10u && b >= 3u * a;
    } else if (!strcmp(v[0], "device") && n == 2u && !cfg->device[0] &&
               strlen(v[1]) < sizeof(cfg->device)) {
        memcpy(cfg->device, v[1], strlen(v[1]) + 1u);
        ok = true;
    }
out:
    return ok;
}

/* Validate all configured endpoints before opening a socket. */
bool plxd_parse_config(plxd_config_t *cfg, const char *file)
{
    FILE *f = fopen(file, "r");
    char line[512], *v[6], *save, *tok;
    unsigned n, lineno = 0u;
    bool ok = false;

    if (f == NULL) {
        perror(file);
        goto out;
    }
    memset(cfg, 0, sizeof(*cfg));
    while (fgets(line, sizeof(line), f)) {
        lineno++;
        if (strlen(line) == sizeof(line) - 1u) {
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
        if (n && !plxd_line(cfg, v, n)) {
            goto out;
        }
    }
    if (ferror(f) || !cfg->local || !cfg->leader || !(cfg->nodes & PLXD_BIT(cfg->leader)) ||
        cfg->nodes == PLXD_BIT(cfg->local) ||
        (cfg->local == cfg->leader && (cfg->domains & (cfg->domains - 1u)))) {
        goto out;
    }
    if (!cfg->tick_us) {
        cfg->tick_us = 100000u;
        cfg->lease_us = 600000u;
    }
    cfg->catalog = (cfg->nodes * UINT64_C(1099511628211)) ^ cfg->leader;
    ok = true;
out:
    if (f != NULL) {
        (void)fclose(f);
        if (!ok) {
            fprintf(stderr, "plexusd: invalid network config %s near line %u\n", file, lineno);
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
    link->fd = socket(AF_INET, SOCK_DGRAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
    if (link->fd < 0 ||
        (cfg->device[0] && setsockopt(link->fd, SOL_SOCKET, SO_BINDTODEVICE, cfg->device,
                                      strlen(cfg->device) + 1u) < 0) ||
        bind(link->fd, (const struct sockaddr *)address, sizeof(*address)) < 0) {
        perror("plexusd: UDP bind");
        goto out;
    }
    ok = true;
out:
    return ok;
}

void plxd_link_close(plxd_link_t *link)
{
    if (link->fd >= 0) {
        (void)close(link->fd);
    }
}

bool plxd_link_send(plxd_link_t *link, unsigned dst, const uint8_t *bytes, size_t size)
{
    const struct sockaddr_in *addr = &link->cfg->addr[dst].udp;
    return sendto(link->fd, bytes, size, 0, (const struct sockaddr *)addr, sizeof(*addr)) == (ssize_t)size;
}

int plxd_link_recv(plxd_link_t *link, unsigned *src, uint8_t *bytes)
{
    struct sockaddr_in sender = {0};
    socklen_t len = sizeof(sender);
    const struct sockaddr_in *addr;
    unsigned i;
    ssize_t n;
    int result = -1;

    n = recvfrom(link->fd, bytes, PLXD_MTU, MSG_TRUNC, (struct sockaddr *)&sender, &len);
    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)) {
        result = 0;
        goto out;
    } else if (n > 0 && n <= PLXD_MTU) {
        PLXD_EACH(i) {
            addr = &link->cfg->addr[i].udp;
            if (i != link->cfg->local && sender.sin_port == addr->sin_port &&
                sender.sin_addr.s_addr == addr->sin_addr.s_addr) {
                *src = i;
                result = (int)n;
                break;
            }
        }
    }
out:
    return result;
}
