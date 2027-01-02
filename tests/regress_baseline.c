/* 2026-12-30 | v0.7 | broad CI thresholds for local publish and snapshot.
 * Run first on an empty test arena. PSS and arena blocks are separate. */
#include "lib/internal.h"
#include "lib/shm_protocol.h"
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>

#define COUNT 100000u
#define TOPIC "rg.local.baseline"
_Static_assert(sizeof(plx_config_t) == 4 && sizeof(plx_topic_stats_t) == 32, "public ABI");
_Static_assert(PLX_ERR_INVAL == -1 && PLX_ERR_NOMEM == -2 && PLX_ERR_NOTFOUND == -5 &&
               PLX_ERR_LIMIT == -7 && PLX_ERR_PROTO == -9 && PLX_ERR_BUSY == -11 &&
               PLX_ERR_IO == -12 && PLX_ERR_TIMEOUT == -13 && PLX_ERR_DELIVERY == -14, "public errors");
_Static_assert(sizeof(plx_shm_ring_t) == 128 && sizeof(plx_meta_t) == 128, "v26 layout");
_Static_assert(PLXD_SET_REQUEST_SIZE == 40 && PLX_SHM_SET_OFFSET == 16768 &&
               PLX_SHM_REGION_BYTES == 20868, "v26 SET slot");

static uint64_t now_ns(void)
{
    struct timespec t;
    uint64_t ns = 0u;

    if (!clock_gettime(CLOCK_MONOTONIC, &t)) {
        ns = (uint64_t)t.tv_sec * 1000000000u + t.tv_nsec;
    }
    return ns;
}

static int pss_kb(void)
{
    FILE *f = fopen("/proc/self/smaps_rollup", "r");
    char line[256];
    int pss = -1;

    if (f) {
        while (fgets(line, sizeof(line), f) && sscanf(line, "Pss: %d", &pss) != 1) {
            continue;
        }
        (void)fclose(f);
    }
    return pss;
}

static int compare(const void *x, const void *y)
{
    uint64_t a = *(const uint64_t *)x, b = *(const uint64_t *)y;
    return (a > b) - (a < b);
}

/* Check real data, local rate, latency tail and bounded memory use. */
int main(void)
{
    static uint64_t times[COUNT];
    uint64_t input[32] = {0}, output[32], start, t, elapsed, rate, p99;
    unsigned i;
    char path[128];
    struct stat st;
    plx_snapshot_t snap;
    plx_ctx_t *ctx = plx_open(NULL);
    int before = pss_kb(), after;
    int result = 1;

    if (!ctx || plx_topic_init(ctx, TOPIC, 65536) != PLX_OK ||
        plx_internal_name(path, sizeof(path), "/dev/shm" PLXD_SHM_NAME_FORMAT) ||
        stat(path, &st) || plx_snapshot(ctx, TOPIC, output, sizeof(output), &snap) != PLX_ERR_NOTFOUND) {
        goto out;
    }
    start = now_ns();
    for (i = 0u; i < COUNT; i++) {
        input[0] = i;
        t = now_ns();
        if (plx_pub(ctx, TOPIC, input, sizeof(input)) != PLX_OK ||
            plx_snapshot(ctx, TOPIC, output, sizeof(output), &snap) != PLX_OK ||
            snap.version != i + 1u || snap.source_version != snap.version || snap.remote ||
            snap.len != sizeof(output) || memcmp(input, output, sizeof(output))) {
            goto out;
        }
        times[i] = now_ns() - t;
    }
    elapsed = now_ns() - start;
    after = pss_kb();
    qsort(times, COUNT, sizeof(times[0]), compare);
    rate = COUNT * UINT64_C(1000000000) / (elapsed ? elapsed : 1);
    p99 = times[COUNT * 99u / 100u - 1u];
    printf("pairs_s=%" PRIu64 " p99_ns=%" PRIu64 " arena_bytes=%lld pss_delta_kb=%d\n",
           rate, p99, (long long)st.st_blocks * 512, after - before);
    if (start && elapsed && rate >= 100000u && p99 <= 10000u && st.st_blocks * 512 <= 131072 &&
        after > 0 && before > 0 && after - before < 4096) {
        result = 0;
    }
out:
    plx_close(ctx);
    return result;
}
