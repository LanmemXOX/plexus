/*
 * 2027-01-02. Standalone storage experiment for tests/footprint.py.
 * One static catalogue, one publisher, one wildcard reader. This is not
 * linked into Plexus. No network, dynamic membership or crash recovery.
 */
#define _GNU_SOURCE
#include <assert.h>
#include <errno.h>
#include <fcntl.h>
#include <linux/futex.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

#define TOPICS 20000u
#define BUCKETS 32768u
#define WORDS ((TOPICS + 63u) / 64u)
#define COMMAND 12u

typedef struct row_s {
    char name[16];
    _Atomic uint64_t version, stamp[2], subscribers;
    _Atomic uint32_t owner, value[2], set_ref;
} row_t;

typedef struct table_s {
    row_t rows[TOPICS];
    uint16_t index[BUCKETS];
    _Atomic uint64_t dirty[WORDS];
    _Atomic uint32_t bell, sleeping;
    uint32_t command; /* This fixture permits just one SET in flight. */
} table_t;

_Static_assert(sizeof(row_t) == 64u, "expected 64-byte state");
_Static_assert(TOPICS < BUCKETS && TOPICS <= UINT16_MAX, "index capacity");

static uint64_t clock_ns(clockid_t id)
{
    struct timespec ts;
    assert(!clock_gettime(id, &ts));
    return (uint64_t)ts.tv_sec * 1000000000u + ts.tv_nsec;
}

/* Index values are one-based. Directory construction finishes before
 * either endpoint is allowed to access the table. */
static uint16_t *find(table_t *t, const char *name)
{
    uint32_t h = 2166136261u;
    for (const char *p = name; *p; ++p) {
        h = (h ^ (unsigned char)*p) * 16777619u;
    }
    for (;;) {
        uint16_t *entry = &t->index[h++ & (BUCKETS - 1u)];
        if (!*entry || !strcmp(t->rows[*entry - 1u].name, name)) {
            return entry;
        }
    }
}

static void init(table_t *t)
{
    for (unsigned i = 0u; i < TOPICS; i++) {
        row_t *r = &t->rows[i];
        snprintf(r->name, sizeof(r->name), "flags/%u", i);
        uint16_t *slot = find(t, r->name);
        assert(!*slot);
        *slot = i + 1u;
        atomic_init(&r->version, 0u);
        atomic_init(&r->owner, 0u);
        atomic_init(&r->subscribers, 0u);
        atomic_init(&r->set_ref, 0u);
        for (unsigned j = 0u; j < 2u; j++) {
            atomic_init(&r->value[j], 0u);
            atomic_init(&r->stamp[j], 0u);
        }
    }
    atomic_init(&t->bell, 0u);
    atomic_init(&t->sleeping, 0u);
    for (unsigned w = 0u; w < WORDS; w++) {
        atomic_init(&t->dirty[w], 0u);
    }
}

static void notify(table_t *t, unsigned i)
{
    if (atomic_load(&t->rows[i].subscribers) & 1u) {
        atomic_fetch_or(&t->dirty[i / 64u], UINT64_C(1) << (i % 64u));
        atomic_fetch_add(&t->bell, 1u);
        if (atomic_exchange(&t->sleeping, 0u)) {
            assert(syscall(SYS_futex, &t->bell, FUTEX_WAKE, 1, NULL, NULL, 0) >= 0);
        }
    }
}

static void publish(table_t *t, unsigned round)
{
    for (unsigned i = 0u; i < TOPICS; i++) {
        char name[16];
        snprintf(name, sizeof(name), "flags/%u", i);
        unsigned pos = *find(t, name) - 1u;
        assert(pos == i);
        row_t *r = &t->rows[pos];
        uint32_t empty = 0u;
        /* Only one writer can own the inactive copy. Failure means busy. */
        assert(atomic_compare_exchange_strong(&r->owner, &empty, 1u));
        uint64_t next = atomic_load(&r->version) + 1u;
        atomic_store_explicit(&r->value[next & 1u], i + TOPICS * round, memory_order_relaxed);
        atomic_store_explicit(&r->stamp[next & 1u], clock_ns(CLOCK_MONOTONIC), memory_order_relaxed);
        atomic_store_explicit(&r->version, next, memory_order_release);
        atomic_store_explicit(&r->owner, 0u, memory_order_release);
        notify(t, pos);
    }
}

/* The supervisor deliberately runs one whole batch before each drain.
 * Every indicated value, name, timestamp and version must be present. */
static void drain(table_t *t, uint64_t *cursor)
{
    unsigned count = 0u;
    for (unsigned w = 0u; w < WORDS; w++) {
        for (uint64_t bits = atomic_exchange(&t->dirty[w], 0u); bits; bits &= bits - 1u) {
            unsigned i = w * 64u + __builtin_ctzll(bits);
            assert(i < TOPICS);
            row_t *r = &t->rows[i];
            uint64_t ver = atomic_load(&r->version);
            uint32_t value = atomic_load(&r->value[ver & 1u]);
            assert(atomic_load(&r->stamp[ver & 1u]) && ver == atomic_load(&r->version));
            assert(!strncmp(r->name, "flags/", 6u) && strtoul(r->name + 6u, NULL, 10) == i);
            assert(ver == cursor[i] + 1u && value == i + TOPICS * cursor[i]);
            cursor[i] = ver;
            count++;
        }
    }
    assert(count == TOPICS);
}

int main(int argc, char **argv)
{
    assert(argc == 2);
    int fd = open(argv[1], O_RDWR);
    assert(fd >= 0 && !ftruncate(fd, sizeof(table_t)));
    table_t *t = mmap(NULL, sizeof(*t), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    assert(t != MAP_FAILED && atomic_is_lock_free(&t->bell) && atomic_is_lock_free(&t->rows->version));
    assert(!close(fd));
    uint64_t *cursor = NULL;
    unsigned round = 0u;
    char cmd;
    setvbuf(stdout, NULL, _IOLBF, 0);
    puts("ok");
    while (scanf(" %c", &cmd) == 1) {
        uint64_t start = clock_ns(CLOCK_PROCESS_CPUTIME_ID);
        row_t *r = &t->rows[COMMAND];
        if (cmd == 'i') {
            init(t);
        } else if (cmd == 's') {
            cursor = calloc(TOPICS, sizeof(*cursor));
            assert(cursor);
            for (unsigned i = 0u; i < TOPICS; i++) {
                assert(!strncmp(t->rows[i].name, "flags/", 6u));
                cursor[i] = atomic_load(&t->rows[i].version);
                atomic_fetch_or(&t->rows[i].subscribers, 1u);
            }
        } else if (cmd == 'd') {
            struct timespec limit = {5, 0};
            uint32_t bell = atomic_load(&t->bell);
            atomic_store(&t->sleeping, 1u);
            puts("waiting");
            int rv = syscall(SYS_futex, &t->bell, FUTEX_WAIT, bell, &limit, NULL, 0);
            assert((!rv || (rv < 0 && errno == EAGAIN)) && atomic_load(&t->bell) != bell);
        } else if (cmd == 'p') {
            publish(t, round++);
        } else if (cmd == 'r') {
            drain(t, cursor);
        } else if (cmd == 'c') {
            assert(!atomic_load(&r->set_ref));
            t->command = 707u;
            atomic_store(&r->set_ref, 1u);
            notify(t, COMMAND);
        } else if (cmd == 'a') {
            assert(atomic_exchange(&t->dirty[0], 0u) == (UINT64_C(1) << COMMAND));
            assert(atomic_load(&r->set_ref) && t->command == 707u);
            assert(cursor[COMMAND] == atomic_load(&r->version));
            atomic_store(&r->set_ref, 0u);
        } else if (cmd == 'w') {
            assert(!atomic_load(&r->set_ref));
        } else {
            return 1;
        }
        printf("ok %llu\n", (unsigned long long)(clock_ns(CLOCK_PROCESS_CPUTIME_ID) - start));
    }
    free(cursor);
    assert(!munmap(t, sizeof(*t)));
    return 0;
}
