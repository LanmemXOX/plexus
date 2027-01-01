/* 单线程事件循环。定时器归上下文持有，纯定时任务不建立 daemon 连接。 */
#include "internal.h"

#include <errno.h>
#include <limits.h>
#include <stdlib.h>

typedef struct plx_timer_s {
    struct plx_timer_s *next;
    uint64_t due, period;
    plx_timer_cb_t callback;
    void *user_data;
    plx_timer_id_t id;
} plx_timer_t;

/* 小规模定时器使用按到期时间排序的链表。相同截止时间按登记顺序执行。 */
static void plx_insert_timer(plx_ctx_t *ctx, plx_timer_t *timer)
{
    plx_timer_t **link = &ctx->timers;
    while (*link && (*link)->due <= timer->due) {
        link = &(*link)->next;
    }
    timer->next = *link;
    *link = timer;
}

static plx_timer_id_t plx_schedule(plx_ctx_t *ctx, int ms, bool periodic,
                                   plx_timer_cb_t cb, void *ud)
{
    if (!ctx || !cb || ms < 0 || (periodic && !ms)) {
        return PLX_ERR_INVAL;
    }
    if (ctx->next_timer_id == INT_MAX) {
        return PLX_ERR_LIMIT;
    }
    uint64_t now = plx_now_ns();
    if (!now) {
        return PLX_ERR_IO;
    }
    plx_timer_t *timer = calloc(1u, sizeof(*timer));
    if (!timer) {
        return PLX_ERR_NOMEM;
    }
    uint64_t delay = (uint64_t)ms * 1000000u;
    timer->id = ctx->next_timer_id++;
    timer->due = now + delay;
    timer->period = periodic ? delay : 0u;
    timer->callback = cb;
    timer->user_data = ud;
    plx_insert_timer(ctx, timer);
    return timer->id;
}

plx_timer_id_t plx_timer(plx_ctx_t *ctx, int period_ms, plx_timer_cb_t cb, void *ud)
{
    return plx_schedule(ctx, period_ms, true, cb, ud);
}

plx_timer_id_t plx_delay(plx_ctx_t *ctx, int delay_ms, plx_timer_cb_t cb, void *ud)
{
    return plx_schedule(ctx, delay_ms, false, cb, ud);
}

int plx_timer_cancel(plx_ctx_t *ctx, plx_timer_id_t id)
{
    if (!ctx || id <= 0) {
        return PLX_ERR_INVAL;
    }
    /* 当前回调可以取消自己的下一轮，回调返回前保持节点有效。 */
    if (ctx->active_timer && ctx->active_timer->id == id && ctx->active_timer->period) {
        ctx->active_timer->period = 0u;
        return PLX_OK;
    }
    plx_timer_t **link = &ctx->timers;
    while (*link && (*link)->id != id) {
        link = &(*link)->next;
    }
    if (!*link) {
        return PLX_ERR_NOTFOUND;
    }
    plx_timer_t *timer = *link;
    *link = timer->next;
    free(timer);
    return PLX_OK;
}

void plx_clear_timers(plx_ctx_t *ctx)
{
    while (ctx->timers) {
        plx_timer_t *timer = ctx->timers;
        ctx->timers = timer->next;
        free(timer);
    }
}

/* 每轮限制回调数，避免连续零延时任务占用全部消息处理机会。 */
static int plx_dispatch_timers(plx_ctx_t *ctx)
{
    uint64_t cutoff = plx_now_ns();
    if (!cutoff) {
        return PLX_ERR_IO;
    }
    for (unsigned i = 0; i < PLX_POLL_BATCH && !ctx->shm.stop_requested; ++i) {
        plx_timer_t *timer = ctx->timers;
        if (!timer || timer->due > cutoff) {
            break;
        }
        ctx->timers = timer->next;
        ctx->active_timer = timer;
        timer->callback(ctx, timer->user_data);
        ctx->active_timer = NULL;
        if (timer->period) {
            uint64_t now = plx_now_ns();
            if (!now) {
                free(timer);
                return PLX_ERR_IO;
            }
            /* 使用原始节拍，跳过回调期间已经过去的周期。 */
            timer->due = now + timer->period - (now - timer->due) % timer->period;
            plx_insert_timer(ctx, timer);
        } else {
            free(timer);
        }
    }
    return PLX_OK;
}

int plx_stop(plx_ctx_t *ctx)
{
    if (!ctx || atomic_load(&ctx->poll_guard) != PLX_RUNNING) {
        return PLX_ERR_INVAL;
    }
    ctx->shm.stop_requested = true;
    return PLX_OK;
}

int plx_run(plx_ctx_t *ctx)
{
    int expected = PLX_IDLE;
    int result = PLX_OK;
    if (!ctx) {
        return PLX_ERR_INVAL;
    }
    if (!atomic_compare_exchange_strong(&ctx->poll_guard, &expected, PLX_RUNNING)) {
        return PLX_ERR_BUSY;
    }
    while (!ctx->shm.stop_requested) {
        struct timespec deadline;
        if (ctx->timers) {
            result = plx_dispatch_timers(ctx);
            if (result < 0 || ctx->shm.stop_requested) {
                break;
            }
        }
        if (ctx->timers) {
            uint64_t due = ctx->timers->due;
            deadline.tv_sec = (time_t)(due / 1000000000u);
            deadline.tv_nsec = (long)(due % 1000000000u);
        }
        if (ctx->subscriptions) {
            int rc = plx_backend_dispatch(ctx, ctx->timers ? &deadline : NULL, true);
            if (rc < 0) {
                result = rc;
                break;
            }
        } else if (ctx->timers) {
            int rc = clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &deadline, NULL);
            if (rc && rc != EINTR) {
                result = PLX_ERR_IO;
                break;
            }
        } else {
            break;
        }
    }
    ctx->shm.stop_requested = false;
    atomic_store(&ctx->poll_guard, PLX_IDLE);
    return result;
}
