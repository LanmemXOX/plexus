/* Exercise one topic across client-table reallocations and sparse bitmap
 * segments. Multiple matching subscriptions still acknowledge independently. */
#include <plexus/plexus.h>
#include <assert.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static const char name[] = "flags_tags/1";

typedef struct {
    plx_ctx_t *ctx;
    plx_sub_id_t sub;
    unsigned hits;
} receiver_t;

static uint32_t expected, kind;

static void record(plx_msg_t *msg, void *arg)
{
    receiver_t *r = arg;
    assert(!strcmp(msg->topic, name) && msg->len == sizeof(expected));
    assert(!memcmp(msg->data, &expected, sizeof(expected)));
    assert(!msg->remote && msg->kind == kind);
    r->hits++;
}

static void check(plx_ctx_t *tx, receiver_t *rx, unsigned count)
{
    for (unsigned cmd = 0; cmd < 2; ++cmd) {
        ++expected;
        kind = cmd ? PLX_MSG_SET : PLX_MSG_PUB;
        if (cmd) {
            assert(!plx_set(tx, name, &expected, sizeof(expected), 0));
        } else {
            assert(!plx_pub(tx, name, &expected, sizeof(expected)));
        }
        for (unsigned i = 0; i < count; ++i) {
            receiver_t *r = &rx[i];
            if (!r->ctx) {
                continue;
            }
            if (cmd && i == count - 1) {
                assert(plx_set_wait(tx, name, 0) == PLX_ERR_BUSY);
            }
            unsigned need = i == count - 1 ? 2 : 1;
            while (r->hits < need) {
                assert(plx_poll(r->ctx, 1000) > 0);
            }
            assert(r->hits == need && !plx_poll(r->ctx, 0));
            r->hits = 0;
        }
        if (cmd) {
            assert(!plx_set_wait(tx, name, 1500));
        }
    }
}

int main(int argc, char **argv)
{
    unsigned count = argc > 1 ? (unsigned)atoi(argv[1]) : 320u;
    assert(count > 256 && count < 4096);
    receiver_t *rx = calloc(count, sizeof(*rx));
    plx_ctx_t *tx = plx_open(NULL);
    assert(tx && rx && !plx_pub(tx, name, &expected, sizeof(expected)));
    for (unsigned i = 0; i < count; ++i) {
        rx[i].ctx = plx_open(NULL);
        assert(rx[i].ctx);
        rx[i].sub = plx_sub(rx[i].ctx, "flags*", record, &rx[i]);
        assert(rx[i].sub > 0);
    }
    assert(plx_sub(rx[count - 1].ctx, "*tags*", record, &rx[count - 1]) > 0);
    check(tx, rx, count);
    for (unsigned i = 1; i < count - 1; ++i) {
        assert(plx_unsubscribe(rx[i].ctx, rx[i].sub) == PLX_OK);
        plx_close(rx[i].ctx);
        rx[i].ctx = NULL;
    }
    check(tx, rx, count);
    plx_close(rx[0].ctx);
    plx_close(rx[count - 1].ctx);
    plx_close(tx);
    free(rx);
    printf("segments ok: %u clients, overlapping SET acknowledgements\n", count);
}
