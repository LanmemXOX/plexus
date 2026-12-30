/* 2026-12-30 | v0.7 | optional single-port PMD, one RX and one TX queue.
 * The deployment supplies a prepared PCI device OR a net_memif test device. */
#define _GNU_SOURCE
#include "daemon/link.h"
#include <arpa/inet.h>
#include <rte_eal.h>
#include <rte_ethdev.h>
#include <rte_mbuf.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define RX_BATCH 32u
#define L2 14u
#define IP 20u
#define UDP 8u
#define PREFIX (L2 + IP + UDP)

typedef struct plxd_pmd_s {
    struct rte_mempool *pool;
    struct rte_mbuf *batch[RX_BATCH];
    struct rte_ether_addr mac;
    uint16_t port, count, next;
    bool eal, configured, started;
} plxd_pmd_t;

static bool plxd_pci_address(const char *s)
{
    size_t i;
    bool valid = strlen(s) == 12u;

    for (i = 0u; valid && i < 12u; i++) {
        if (i == 4u || i == 7u) {
            valid = s[i] == ':';
        } else if (i == 10u) {
            valid = s[i] == '.';
        } else {
            valid = strchr("0123456789abcdefABCDEF", s[i]) != NULL;
        }
    }
    return valid;
}

/* EAL runs in the network thread. Never enumerate arbitrary physical ports. */
bool plxd_pmd_open(plxd_link_t *link)
{
    plxd_pmd_t *p = calloc(1u, sizeof(*p));
    struct rte_eth_conf conf = {0};
    uint16_t rx = 512u, tx = 512u;
    char dev[256], cpu[16], prefix[40];
    char *args[16] = {"plexusd", "-l", cpu, "--file-prefix", prefix, "--no-telemetry"};
    int argc = 6;
    int socket_id;
    bool ok = false;

    if (!p) {
        goto out;
    }
    link->pmd = p;
    (void)snprintf(cpu, sizeof(cpu), "%u", link->cfg->cpu);
    (void)snprintf(prefix, sizeof(prefix), "plexus-%ld", (long)getpid());
    memcpy(dev, link->cfg->dpdk, sizeof(dev));
    if (!strncmp(dev, "net_memif0,", 11u)) {
        args[argc++] = "--no-pci";
        args[argc++] = "--no-huge";
        args[argc++] = "--no-shconf";
        args[argc++] = "--vdev";
    } else if (plxd_pci_address(dev)) {
        args[argc++] = "-a";
    } else {
        fprintf(stderr, "plexusd: expected PCI address or net_memif0 test device\n");
        goto out;
    }
    args[argc++] = dev;
    if (rte_eal_init(argc, args) < 0) {
        goto out;
    }
    p->eal = true;
    if (rte_eth_dev_count_avail() != 1u) {
        fprintf(stderr, "plexusd: expected exactly one DPDK port\n");
        goto out;
    }
    p->port = rte_eth_find_next_owned_by(0, RTE_ETH_DEV_NO_OWNER);
    if (!rte_eth_dev_is_valid_port(p->port) || rte_eth_dev_configure(p->port, 1, 1, &conf) < 0) {
        goto out;
    }
    p->configured = true;
    socket_id = rte_eth_dev_socket_id(p->port);
    if (rte_eth_dev_adjust_nb_rx_tx_desc(p->port, &rx, &tx) != 0) {
        goto out;
    }
    p->pool = rte_pktmbuf_pool_create("plx-packets", rx + tx + 2047u, 128, 0,
                                     RTE_MBUF_DEFAULT_BUF_SIZE, socket_id);
    if (p->pool == NULL || rte_eth_rx_queue_setup(p->port, 0, rx, socket_id, NULL, p->pool) != 0 ||
        rte_eth_tx_queue_setup(p->port, 0, tx, socket_id, NULL) != 0 || rte_eth_dev_start(p->port) != 0) {
        goto out;
    }
    p->started = true;
    if (rte_eth_macaddr_get(p->port, &p->mac) < 0) {
        goto out;
    }
    fprintf(stderr, "plexusd: PMD port=%u cpu=%s MAC=" RTE_ETHER_ADDR_PRT_FMT "\n",
            p->port, cpu, RTE_ETHER_ADDR_BYTES(&p->mac));
    ok = true;
out:
    return ok;
}

void plxd_pmd_close(plxd_link_t *link)
{
    plxd_pmd_t *p = link->pmd;

    while (p->next < p->count) {
        rte_pktmbuf_free(p->batch[p->next++]);
    }
    if (p->started) {
        (void)rte_eth_dev_stop(p->port);
    }
    if (p->configured) {
        (void)rte_eth_dev_close(p->port);
    }
    if (p->pool) {
        rte_mempool_free(p->pool);
    }
    if (p->eal) {
        (void)rte_eal_cleanup();
    }
    free(p);
    link->pmd = NULL;
}

static uint16_t read16(const uint8_t *b)
{
    return ((uint16_t)b[0] << 8) | b[1];
}

static void write16(uint8_t *b, uint16_t v)
{
    b[0] = v >> 8;
    b[1] = (uint8_t)v;
}

static uint16_t checksum(const uint8_t *b, size_t size, uint32_t sum)
{
    while (size >= 2u) {
        sum += read16(b);
        b += 2;
        size -= 2u;
    }
    if (size) {
        sum += (uint16_t)b[0] << 8;
    }
    while (sum >> 16) {
        sum = (sum & 65535u) + (sum >> 16);
    }
    return (uint16_t)~sum;
}

/* IPv4 addresses precede UDP contiguously, complete the pseudo-header in sum. */
static uint16_t udp_checksum(const uint8_t *ip, size_t len)
{
    return checksum(ip + 12, 8u + len, IPPROTO_UDP + len);
}

bool plxd_pmd_send(plxd_link_t *link, unsigned dst, const uint8_t *bytes, size_t size)
{
    plxd_pmd_t *p = link->pmd;
    const plxd_address_t *src = &link->cfg->addr[link->cfg->local];
    const plxd_address_t *to = &link->cfg->addr[dst];
    struct rte_mbuf *m = rte_pktmbuf_alloc(p->pool);
    uint8_t *eth, *ip, *udp;
    uint16_t sum;
    bool sent = false;

    if (!m || size > PLXD_MTU) {
        goto out;
    }
    eth = (uint8_t *)rte_pktmbuf_append(m, PREFIX + size);
    if (!eth) {
        goto out;
    }
    memset(eth, 0, PREFIX);
    memcpy(eth, to->mac, 6u);
    memcpy(eth + 6, p->mac.addr_bytes, 6u);
    write16(eth + 12, 0x0800u);
    ip = eth + L2;
    ip[0] = 0x45;
    write16(ip + 2, IP + UDP + size);
    write16(ip + 6, 0x4000u);
    ip[8] = 1u;
    ip[9] = IPPROTO_UDP;
    memcpy(ip + 12, &src->udp.sin_addr, 4u);
    memcpy(ip + 16, &to->udp.sin_addr, 4u);
    write16(ip + 10, checksum(ip, IP, 0u));
    udp = ip + IP;
    memcpy(udp, &src->udp.sin_port, 2u);
    memcpy(udp + 2, &to->udp.sin_port, 2u);
    write16(udp + 4, UDP + size);
    memcpy(udp + UDP, bytes, size);
    sum = udp_checksum(ip, UDP + size);
    write16(udp + 6, sum ? sum : 65535u);
    sent = rte_eth_tx_burst(p->port, 0, &m, 1) == 1;
out:
    if (m && !sent) {
        rte_pktmbuf_free(m);
    }
    return sent;
}

int plxd_pmd_recv(plxd_link_t *link, unsigned *src, uint8_t *bytes)
{
    plxd_pmd_t *p = link->pmd;
    const plxd_address_t *dst = &link->cfg->addr[link->cfg->local];
    const plxd_address_t *from;
    struct rte_mbuf *m = NULL;
    const uint8_t *eth, *ip, *udp;
    unsigned i;
    size_t size;
    int result = -1;

    if (p->next == p->count) {
        p->next = 0u;
        p->count = rte_eth_rx_burst(p->port, 0, p->batch, RX_BATCH);
        if (!p->count) {
            result = 0;
            goto out;
        }
    }
    m = p->batch[p->next++];
    size = rte_pktmbuf_pkt_len(m);
    if (size <= PREFIX || size > PREFIX + PLXD_MTU || !rte_pktmbuf_is_contiguous(m)) {
        goto out;
    }
    eth = rte_pktmbuf_mtod(m, const uint8_t *);
    ip = eth + L2;
    udp = ip + IP;
    if (memcmp(eth, p->mac.addr_bytes, 6u) || read16(eth + 12) != 0x0800 ||
        ip[0] != 0x45 || read16(ip + 2) != size - L2 || (read16(ip + 6) & 0xbfffu) ||
        !ip[8] || ip[9] != IPPROTO_UDP || checksum(ip, IP, 0u) ||
        memcmp(ip + 16, &dst->udp.sin_addr, 4u) || memcmp(udp + 2, &dst->udp.sin_port, 2u) ||
        read16(udp + 4) != size - L2 - IP || !read16(udp + 6) || udp_checksum(ip, size - L2 - IP)) {
        goto out;
    }
    PLXD_EACH(i) {
        from = &link->cfg->addr[i];
        if (from->has_mac && !memcmp(eth + 6, from->mac, 6u) &&
            !memcmp(ip + 12, &from->udp.sin_addr, 4u) && !memcmp(udp, &from->udp.sin_port, 2u)) {
            *src = i;
            memcpy(bytes, udp + UDP, size - PREFIX);
            result = (int)(size - PREFIX);
            break;
        }
    }
out:
    if (m) {
        rte_pktmbuf_free(m);
    }
    return result;
}
