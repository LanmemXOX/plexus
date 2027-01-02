/* Native counterpart of memory.py. No per-topic Python state in measured processes. */
#include <plexus/plexus.h>

#include <assert.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define TOPICS 20000u

static unsigned received, commands;
static unsigned char seen[TOPICS];

static void receive(plx_msg_t *msg, void *unused)
{
    (void)unused;
    assert(msg->len == 4 && !strncmp(msg->topic, "flags/", 6));
    uint32_t i = (uint32_t)strtoul(msg->topic + 6, NULL, 10), value;
    memcpy(&value, msg->data, sizeof(value));
    assert(i < TOPICS);
    if (msg->kind == PLX_MSG_SET) {
        assert(i == 12 && value == 707);
        commands++;
        return;
    }
    assert(value == i + TOPICS * seen[i] && msg->version == 1u + seen[i]);
    seen[i]++;
    received++;
}

int main(void)
{
    char cmd, name[PLX_MAX_TOPIC + 1u];
    unsigned round = 0u;
    plx_ctx_t *ctx = plx_open(NULL);

    assert(ctx);
    setvbuf(stdout, NULL, _IOLBF, 0);
    puts("ok");
    while (scanf(" %c", &cmd) == 1) {
        if (cmd == 's' || cmd == 'l') {
            if (cmd == 'l') {
                memset(seen, 1, sizeof(seen)); /* Late join expects only version 2. */
            }
            assert(plx_sub(ctx, "flags/*", receive, NULL) > 0);
        } else if (cmd == 'p') {
            for (uint32_t i = 0u; i < TOPICS; i++) {
                uint32_t value = i + round * TOPICS;
                snprintf(name, sizeof(name), "flags/%u", i);
                assert(plx_pub(ctx, name, &value, sizeof(value)) == 0);
            }
            round++;
        } else if (cmd == 'r') {
            while (received < TOPICS) {
                assert(plx_poll(ctx, 2000) > 0);
            }
            assert(received == TOPICS && !plx_poll(ctx, 0));
        } else if (cmd == 'c') {
            uint32_t value = 707u;
            assert(!plx_set(ctx, "flags/12", &value, sizeof(value), 100));
        } else if (cmd == 'a') {
            assert(plx_poll(ctx, 1000) > 0 && commands == 1);
        } else if (cmd == 'w') {
            assert(!plx_set_wait(ctx, "flags/12", 1000));
        } else {
            return 1;
        }
        puts("ok");
    }
    plx_close(ctx);
    return 0;
}
