/* Independent contexts, unbound route receipts and the reserved SET window. */
#include "daemon/set.h"
#include "lib/internal.h"

#include <assert.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static unsigned callbacks;

static void receive(plx_msg_t *msg, void *unused)
{
    (void)unused;
    assert(!msg->remote && msg->len == 1u);
    if (!callbacks) {
        assert(msg->kind == PLX_MSG_PUB && msg->stamp_ns && msg->version == 1u &&
               msg->source_version == 1u && !msg->delivery_id);
    } else {
        assert(msg->kind == PLX_MSG_SET && msg->delivery_id && !msg->version);
    }
    callbacks++;
}

static void *poll_context(void *ctx)
{
    assert(plx_poll(ctx, 2000) == 1);
    return NULL;
}

static void contexts(void)
{
    pthread_t thread;
    plx_ctx_t *rx = plx_open(NULL), *tx = plx_open(NULL);
    plx_topic_stats_t stats = {.size = sizeof(stats)};
    const char *name = "review.a";
    int id;

    assert(rx && tx);
    id = plx_subscribe(rx, "review.*", receive, NULL);
    assert(id > 0 && plx_topic_init(tx, name, 65536) == PLX_OK);
    assert(plx_topic_stats(rx, name, &stats) == PLX_OK && !stats.publishes);
    assert(pthread_create(&thread, NULL, poll_context, rx) == 0);
    assert(plx_pub(tx, name, "a", 1u) == PLX_OK);
    assert(pthread_join(thread, NULL) == 0 && callbacks == 1u);
    assert(plx_set(tx, name, "b", 1u, 0) == PLX_OK);
    assert(plx_poll(rx, 2000) == 1 && callbacks == 2u);
    assert(plx_set_wait(tx, name, 500) == PLX_OK);
    assert(plx_unsubscribe(rx, id) == PLX_OK);
    assert(!rx->shm.topics && !rx->shm.last_topic);
    plx_close(tx);
    plx_close(rx);
}

static void receipts(void)
{
    size_t bytes = PLXD_RECEIPT_OFFSET(16u);
    plx_meta_t *meta = aligned_alloc(_Alignof(plx_meta_t), bytes);
    assert(meta);
    memset(meta, 0, 3u * sizeof(*meta));
    for (unsigned i = 0u; i < 3u; i++) {
        meta[i].index = i;
        memset(plx_receipt(&meta[i]), 0, sizeof(plx_receipt_t));
    }
    plxd_sets_t *sets = plxd_sets_open(meta);

    assert(sets);
    plxd_sets_confirm(sets, 0u, 1u, 1u, 0u);
    plxd_sets_confirm(sets, PLXD_ROUTES + 1u, 1u, 1u, 0u);
    plxd_sets_confirm(sets, 1u, 1u, 1u, 0u);
    assert(!atomic_load(&plx_receipt(meta)->revision));
    plxd_sets_bind(sets, -1, 0u);
    plxd_sets_confirm(sets, 1u, 2u, 4u, 17u);
    plxd_sets_confirm(sets, 1u, 1u, 4u, 19u);
    assert(atomic_load(&plx_receipt(meta)->floor) == 17u);
    plxd_sets_bind(sets, 2, 1u);
    assert(plxd_sets_filter(sets, 1u, 0u, SLOT(2), 1u));
    plxd_sets_bind(sets, 66, 2u);
    atomic_store(&meta[1].set_state, 1);
    /* A reservation in the first page must not delay another page. */
    assert(plxd_sets_filter(sets, 1u, 1u, SLOT(66), 2u));
    assert(PLXD_SET_REMOTE(atomic_load(&meta[2].set_members)) == 1u);
    assert(!plxd_sets_filter(sets, 1u, 0u, 0u, 2u));
    assert(PLXD_SET_REMOTE(atomic_load(&meta[1].set_members)) == 1u);
    atomic_store(&meta[1].set_state, 0);
    assert(plxd_sets_filter(sets, 1u, 0u, 0u, 2u));
    assert(PLXD_SET_REMOTE(atomic_load(&meta[1].set_members)) == 0u);
    assert(PLXD_SET_REMOTE(atomic_load(&meta[2].set_members)) == 1u);
    plxd_sets_close(sets);
    free(meta);
}

int main(void)
{
    receipts();
    contexts();
    puts("unbound confirmations, SET reservation, threaded contexts, callback metadata, mapping release");
    return 0;
}
