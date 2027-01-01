/* Common end-to-end header, unchanged across both physical hops. */
#ifndef PLXD_WIRE_H_
#define PLXD_WIRE_H_
#include <stdint.h>

#define WIRE_VERSION 3u
#define HEADER 52u

enum plxd_type {
    HELLO = 1, WELCOME, ADMIT, GRANT, FILTER, FILTER_ACK, OFFER, PROBE, PROBE_REPLY,
    LINK_STATE, SLOTS, EXT = 17, SET, SET_ACK, RETIRE,
    INTEREST, INTEREST_ACK, BIND, BIND_ACK, SAMPLE, COMMAND, RECEIPT, CANCEL
};

/* Explicit little-endian wire values; no C padding or unaligned loads. */
static inline void put(uint8_t *p, uint64_t v, unsigned bytes)
{
    unsigned i;
    for (i = 0u; i < bytes; i++) {
        p[i] = (uint8_t)(v >> (8u * i));
    }
}

static inline uint64_t get(const uint8_t *p, unsigned bytes)
{
    uint64_t v = 0u;
    unsigned i;
    for (i = 0u; i < bytes; i++) {
        v |= (uint64_t)p[i] << (8u * i);
    }
    return v;
}

#endif
