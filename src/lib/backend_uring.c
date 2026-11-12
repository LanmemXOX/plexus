/*
 * 创建日期: 2026-11-11
 * 功能: Plexus lib 的原生 Linux io_uring 本机数据报后端。
 * 历史:
 *   2026-11-11 增加无 liburing 依赖的 SENDMSG/RECVMSG A/B 实现。
 *   2026-11-11 发布等待发送 CQE，有限接收使用链式超时并回收全部请求。
 *   2026-11-11 发送改用 IORING_OP_SEND 携带端点地址，规避内核 SENDMSG
 *              路径偶发 0 字节完成。
 */

#include "internal.h"

#if PLX_BACKEND == PLX_BACKEND_IO_URING

#include <errno.h>
#include <linux/io_uring.h>
#include <stdatomic.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <sys/uio.h>
#include <unistd.h>

#define PLX_URING_ENTRIES 16u
#define PLX_URING_RECV_BATCH 8u
#define PLX_URING_RECV_BATCH_BASE UINT64_C(100)
#define PLX_URING_SEND UINT64_C(1)
#define PLX_URING_RECV UINT64_C(2)
#define PLX_URING_TIMEOUT UINT64_C(3)

extern long int syscall(long int number, ...);

typedef struct plx_uring_s {
    int fd;
    void *sq_ring;
    size_t sq_ring_size;
    void *cq_ring;
    size_t cq_ring_size;
    struct io_uring_sqe *sqes;
    size_t sqes_size;
    _Atomic unsigned int *sq_head;
    _Atomic unsigned int *sq_tail;
    unsigned int *sq_array;
    struct io_uring_cqe *cqes;
    _Atomic unsigned int *cq_head;
    _Atomic unsigned int *cq_tail;
    unsigned int sq_entries;
    unsigned int sq_mask;
    unsigned int cq_mask;
    unsigned int sq_local_tail;
    unsigned int sq_submit_tail;
    unsigned int cq_local_head;
} plx_uring_t;

typedef struct plx_uring_send_request_s {
    struct sockaddr_un address;
    uint8_t frame[PLX_FRAME_SIZE];
} plx_uring_send_request_t;

typedef struct plx_uring_receive_request_s {
    struct msghdr msg;
    struct iovec iov;
    struct __kernel_timespec timeout;
    uint8_t frame[PLX_FRAME_SIZE];
} plx_uring_receive_request_t;

typedef struct plx_uring_state_s {
    plx_uring_t ring;
    plx_uring_send_request_t send;
    plx_uring_receive_request_t receive;
    plx_uring_receive_request_t receive_batch[PLX_URING_RECV_BATCH];
    bool failed;
} plx_uring_state_t;

/* 在无未竟请求的正常路径关闭 ring 并解除全部用户映射。 */
static void plx_uring_release(plx_uring_t *ring)
{
    if (ring->fd >= 0) {
        (void)close(ring->fd); /* 正常路径已回收全部 CQE，不存在未竟请求。 */
        ring->fd = -1;
    }
    if (ring->sqes != NULL) {
        (void)munmap(ring->sqes, ring->sqes_size); /* 释放已映射的 SQE 数组。 */
        ring->sqes = NULL;
    }
    if (ring->cq_ring != NULL && ring->cq_ring != ring->sq_ring) {
        (void)munmap(ring->cq_ring, ring->cq_ring_size); /* 释放独立 CQ 映射。 */
        ring->cq_ring = NULL;
    }
    if (ring->sq_ring != NULL) {
        (void)munmap(ring->sq_ring, ring->sq_ring_size); /* 释放 SQ 或联合映射。 */
        ring->sq_ring = NULL;
        ring->cq_ring = NULL;
    }
}

/* 永久失效后端并关闭 ring，保留异步取消仍引用的堆存储。 */
static int plx_uring_fail(plx_uring_state_t *state)
{
    state->failed = true;
    if (state->ring.fd >= 0) {
        (void)close(state->ring.fd); /* 触发取消；完成释放可由内核异步进行。 */
        state->ring.fd = -1;
    }
    /* 请求存储和映射保留到进程退出，避免异步释放期间出现悬空引用。 */
    return PLX_ERR_IO;
}

/* 创建原始 io_uring，映射 SQ/CQ/SQE 并解析队列偏移。 */
static int plx_uring_setup(plx_uring_t *ring)
{
    struct io_uring_params params;
    void *mapped = NULL;
    size_t map_size = 0;
    long rv = -1;
    int result = PLX_OK;

    (void)memset(&params, 0, sizeof(params)); /* 返回值仅为目标地址，无需处理。 */
    rv = syscall(__NR_io_uring_setup, PLX_URING_ENTRIES, &params);
    if (rv < 0) {
        result = PLX_ERR_IO;
        goto out;
    }
    ring->fd = (int)rv;

    ring->sq_ring_size = params.sq_off.array +
                         params.sq_entries * sizeof(unsigned int);
    ring->cq_ring_size = params.cq_off.cqes +
                         params.cq_entries * sizeof(struct io_uring_cqe);

    if ((params.features & IORING_FEAT_SINGLE_MMAP) != 0u) {
        map_size = ring->sq_ring_size > ring->cq_ring_size ?
                   ring->sq_ring_size : ring->cq_ring_size;
        mapped = mmap(NULL, map_size, PROT_READ | PROT_WRITE,
                      MAP_SHARED, ring->fd, IORING_OFF_SQ_RING);
        if (mapped == MAP_FAILED) {
            result = PLX_ERR_IO;
            goto ring_fail;
        }
        ring->sq_ring = mapped;
        ring->cq_ring = mapped;
        ring->sq_ring_size = map_size;
        ring->cq_ring_size = map_size;
    } else {
        mapped = mmap(NULL, ring->sq_ring_size, PROT_READ | PROT_WRITE,
                      MAP_SHARED, ring->fd, IORING_OFF_SQ_RING);
        if (mapped == MAP_FAILED) {
            result = PLX_ERR_IO;
            goto ring_fail;
        }
        ring->sq_ring = mapped;

        mapped = mmap(NULL, ring->cq_ring_size, PROT_READ | PROT_WRITE,
                      MAP_SHARED, ring->fd, IORING_OFF_CQ_RING);
        if (mapped == MAP_FAILED) {
            result = PLX_ERR_IO;
            goto ring_fail;
        }
        ring->cq_ring = mapped;
    }

    ring->sqes_size = params.sq_entries * sizeof(struct io_uring_sqe);
    mapped = mmap(NULL, ring->sqes_size, PROT_READ | PROT_WRITE,
                  MAP_SHARED, ring->fd, IORING_OFF_SQES);
    if (mapped == MAP_FAILED) {
        result = PLX_ERR_IO;
        goto ring_fail;
    }
    ring->sqes = mapped;

    ring->sq_head = (_Atomic unsigned int *)
                    ((char *)ring->sq_ring + params.sq_off.head);
    ring->sq_tail = (_Atomic unsigned int *)
                    ((char *)ring->sq_ring + params.sq_off.tail);
    ring->sq_array = (unsigned int *)
                     ((char *)ring->sq_ring + params.sq_off.array);
    ring->cq_head = (_Atomic unsigned int *)
                    ((char *)ring->cq_ring + params.cq_off.head);
    ring->cq_tail = (_Atomic unsigned int *)
                    ((char *)ring->cq_ring + params.cq_off.tail);
    ring->cqes = (struct io_uring_cqe *)
                 ((char *)ring->cq_ring + params.cq_off.cqes);
    ring->sq_entries = params.sq_entries;
    ring->sq_mask = *(unsigned int *)
                    ((char *)ring->sq_ring + params.sq_off.ring_mask);
    ring->cq_mask = *(unsigned int *)
                    ((char *)ring->cq_ring + params.cq_off.ring_mask);
    ring->sq_local_tail = atomic_load_explicit(ring->sq_tail,
                                               memory_order_relaxed);
    ring->sq_submit_tail = ring->sq_local_tail;
    ring->cq_local_head = atomic_load_explicit(ring->cq_head,
                                               memory_order_relaxed);
    goto out;

ring_fail:
    plx_uring_release(ring);
out:
    return result;
}

/* 按 acquire/release 语义预留一个 SQE，满队列时返回 NULL。 */
static struct io_uring_sqe *plx_uring_get_sqe(plx_uring_t *ring)
{
    struct io_uring_sqe *sqe = NULL;
    unsigned int head = 0;
    unsigned int index = 0;

    head = atomic_load_explicit(ring->sq_head, memory_order_acquire);
    if (ring->sq_local_tail - head >= ring->sq_entries) {
        goto out;
    }

    index = ring->sq_local_tail & ring->sq_mask;
    sqe = &ring->sqes[index];
    (void)memset(sqe, 0, sizeof(*sqe)); /* 返回值仅为目标地址，无需处理。 */
    ring->sq_array[index] = index;
    ring->sq_local_tail++;

out:
    return sqe;
}

/* 发布本地 SQ tail，并提交本批次全部待提交 SQE。 */
static int plx_uring_submit(plx_uring_t *ring)
{
    unsigned int tail = ring->sq_local_tail;
    unsigned int count = 0;
    unsigned int submitted = 0;
    long rv = -1;
    int result = PLX_OK;

    atomic_store_explicit(ring->sq_tail, tail, memory_order_release);
    while (ring->sq_submit_tail != tail) {
        count = tail - ring->sq_submit_tail;
        rv = syscall(__NR_io_uring_enter, ring->fd, count, 0u, 0u, NULL, 0u);
        if (rv < 0) {
            if (errno == EINTR) {
                continue;
            }
            result = PLX_ERR_IO;
            break;
        }
        submitted = (unsigned int)rv;
        if (submitted == 0u || submitted > count) {
            result = PLX_ERR_IO;
            break;
        }
        ring->sq_submit_tail += submitted;
    }
    return result;
}

/* 非阻塞读取并推进一个 CQE，空完成队列返回 false。 */
static bool plx_uring_peek_cqe(plx_uring_t *ring,
                               struct io_uring_cqe *completion)
{
    unsigned int tail = 0;
    unsigned int index = 0;
    bool found = false;

    tail = atomic_load_explicit(ring->cq_tail, memory_order_acquire);
    if (ring->cq_local_head == tail) {
        goto out;
    }

    index = ring->cq_local_head & ring->cq_mask;
    *completion = ring->cqes[index];
    ring->cq_local_head++;
    atomic_store_explicit(ring->cq_head, ring->cq_local_head,
                          memory_order_release);
    found = true;

out:
    return found;
}

/* 阻塞等待一个 CQE；EINTR 重试，其他 enter 错误统一返回 IO。 */
static int plx_uring_wait_cqe(plx_uring_t *ring,
                              struct io_uring_cqe *completion)
{
    long rv = -1;
    bool found = false;
    int result = PLX_OK;

    for (;;) {
        found = plx_uring_peek_cqe(ring, completion);
        if (found) {
            break;
        }
        rv = syscall(__NR_io_uring_enter, ring->fd, 0u, 1u,
                     IORING_ENTER_GETEVENTS, NULL, 0u);
        if (rv < 0) {
            if (errno == EINTR) {
                continue;
            }
            result = PLX_ERR_IO;
            break;
        }
    }
    return result;
}

/*
 * 功能：创建并映射原生 io_uring 实例。
 * 入参 plx：已分配且 backend_state 为空的上下文。
 * 返回值：成功返回 PLX_OK；内存或系统调用失败返回负数。
 * 备注：使用两个 SQE，不启用 SQPOLL、IOPOLL 或 liburing。
 */
int plx_backend_init(plx_ctx_t *plx)
{
    plx_uring_state_t *state = NULL;
    int result = PLX_OK;

    state = calloc(1u, sizeof(*state));
    if (state == NULL) {
        result = PLX_ERR_NOMEM;
        goto out;
    }
    state->ring.fd = -1;
    plx->backend_state = state;

    result = plx_uring_setup(&state->ring);
    if (result != PLX_OK) {
        goto state_fail;
    }
    goto out;

state_fail:
    free(state);
    state = NULL;
    plx->backend_state = NULL;
out:
    return result;
}

/*
 * 功能：正常路径解除 io_uring 映射并释放私有状态。
 * 入参 plx：上下文，backend_state 可以为空。
 * 返回值：无。
 * 备注：灾难性失败状态的请求存储保留到进程退出，防止异步释放引用失效内存。
 */
void plx_backend_destroy(plx_ctx_t *plx)
{
    plx_uring_state_t *state = NULL;

    state = plx->backend_state;
    if (state == NULL) {
        goto out;
    }
    if (state->failed) {
        plx->backend_state = NULL;
        goto out;
    }
    plx_uring_release(&state->ring);
    free(state);
    state = NULL;
    plx->backend_state = NULL;

out:
    return;
}

/*
 * 功能：检查 io_uring 后端是否可接受新操作。
 * 入参 plx：已初始化的上下文。
 * 返回值：正常返回 PLX_OK；ring 已失效返回 PLX_ERR_IO。
 * 备注：即使没有订阅端点，公共发布入口也会先调用本检查。
 */
int plx_backend_check(plx_ctx_t *plx)
{
    plx_uring_state_t *state = plx->backend_state;
    int result = PLX_OK;

    if (state->failed) {
        result = PLX_ERR_IO;
    }
    return result;
}

/*
 * 功能：完成 io_uring 后端的订阅登记。
 * 入参 plx：已绑定 AF_UNIX 地址的上下文。
 * 返回值：正常返回 PLX_OK；ring 已失效返回 PLX_ERR_IO。
 * 备注：此最简后端在 plx_poll 内提交一次性 RECVMSG，无持久注册。
 */
int plx_backend_subscribe(plx_ctx_t *plx)
{
    plx_uring_state_t *state = plx->backend_state;
    int result = PLX_OK;

    if (state->failed) {
        result = PLX_ERR_IO;
    }
    return result;
}

/*
 * 功能：完成 io_uring 后端的退订清理。
 * 入参 plx：仍处于已订阅状态的上下文。
 * 返回值：始终返回 PLX_OK。
 * 备注：每次 plx_poll 返回前已回收请求，因此无持续兴趣可删除。
 */
int plx_backend_unsubscribe(plx_ctx_t *plx)
{
    int result = PLX_OK;

    (void)plx; /* 当前后端无持久请求需要取消。 */
    return result;
}

/*
 * 功能：提交 SEND（携带目标端点，等价非阻塞 sendto）并等待对应 CQE，
 *       发送一个完整数据报。
 * 入参 plx：已持有有效 socket 的上下文。
 * 入参 address：目标 AF_UNIX 端点地址。
 * 入参 frame：完整发送帧。
 * 入参 frame_len：发送帧长度。
 * 返回值：成功或端点已消失返回 PLX_OK；接收队列已满返回 PLX_ERR_AGAIN；
 *         其他发送失败返回 PLX_ERR_IO。
 * 备注：发送参数复制到私有堆请求存储，正常路径回收 CQE 后再复用；数据缓冲直接
 *       由 SQE 引用，不经过内核 SENDMSG 的 msghdr 导入路径，规避其偶发 0 字节完成。
 */
int plx_backend_send(plx_ctx_t *plx, const struct sockaddr_un *address,
                     const uint8_t *frame, size_t frame_len)
{
    plx_uring_state_t *state = plx->backend_state;
    plx_uring_send_request_t *request = NULL;
    struct io_uring_sqe *sqe = NULL;
    struct io_uring_cqe completion;
    int send_error = 0;
    int result = PLX_OK;

    (void)memset(&completion, 0, sizeof(completion)); /* 返回值仅为目标地址，无需处理。 */
    if (state->failed) {
        result = PLX_ERR_IO;
        goto out;
    }
    request = &state->send;
    if (frame_len > sizeof(request->frame)) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    (void)memset(request, 0, sizeof(*request)); /* 返回值仅为目标地址，无需处理。 */
    /* 以下 memcpy 返回值仅为目标地址，无需处理。 */
    (void)memcpy(&request->address, address, sizeof(request->address));
    (void)memcpy(request->frame, frame, frame_len);

    sqe = plx_uring_get_sqe(&state->ring);
    if (sqe == NULL) {
        result = plx_uring_fail(state);
        goto out;
    }
    /*
     * 使用 IORING_OP_SEND 并以 addr2/addr_len 携带目标端点，等价于 sendto。
     * 本环境实测内核 SENDMSG 请求路径（msghdr/iovec 导入与每环 netmsg 缓存复用）
     * 会偶发以 res=0 完成并投递空数据报，空帧到收端被判定为 PLX_ERR_PROTO。
     */
    sqe->opcode = IORING_OP_SEND;
    sqe->fd = plx->fd;
    sqe->addr = (uint64_t)(uintptr_t)request->frame;
    sqe->len = (uint32_t)frame_len;
    sqe->addr2 = (uint64_t)(uintptr_t)&request->address;
    sqe->addr_len = (uint16_t)sizeof(request->address);
    sqe->msg_flags = MSG_NOSIGNAL | MSG_DONTWAIT;
    sqe->user_data = PLX_URING_SEND;

    result = plx_uring_submit(&state->ring);
    if (result != PLX_OK) {
        result = plx_uring_fail(state);
        goto out;
    }
    result = plx_uring_wait_cqe(&state->ring, &completion);
    if (result != PLX_OK) {
        result = plx_uring_fail(state);
        goto out;
    }
    if (completion.user_data != PLX_URING_SEND) {
        result = plx_uring_fail(state);
        goto out;
    }

    if (completion.res < 0) {
        send_error = -completion.res;
        if (send_error == EAGAIN || send_error == EWOULDBLOCK) {
            result = PLX_ERR_AGAIN;
        } else if (send_error != ENOENT && send_error != ECONNREFUSED) {
            result = PLX_ERR_IO;
        }
        goto out;
    }
    if ((size_t)completion.res != frame_len) {
        result = PLX_ERR_IO;
    }

out:
    return result;
}

/*
 * 功能：提交一次 RECVMSG 并回收该请求的完成结果。
 * 入参 state：已初始化的 io_uring 后端状态。
 * 入参 plx：持有订阅 socket 的上下文。
 * 入参 timeout_ms：大于等于 0 时链接超时请求；-1 表示持续等待。
 * 入参 drain：true 时不等待，仅在数据已到达时收取（MSG_DONTWAIT）。
 * 出参 received：收到数据报时写回字节数，未收到时写回 -1。
 * 返回值：收到一个数据报返回 1；超时或暂无数据返回 0；失败返回 PLX_ERR_* 负数。
 * 备注：请求存储复用状态内的单一接收缓冲区，调用方须在下一个请求前完成帧处理。
 */
static int plx_uring_receive_once(plx_uring_state_t *state, plx_ctx_t *plx,
                                  int timeout_ms, bool drain, ssize_t *received)
{
    plx_uring_receive_request_t *request = &state->receive;
    struct io_uring_sqe *receive_sqe = NULL;
    struct io_uring_sqe *timeout_sqe = NULL;
    struct io_uring_cqe completion;
    bool use_timeout = (timeout_ms >= 0) && !drain;
    bool receive_done = false;
    bool timeout_done = false;
    int expected = use_timeout ? 2 : 1;
    int completed = 0;
    int receive_result = 0;
    int timeout_result = 0;
    int result = PLX_OK;

    (void)memset(&completion, 0, sizeof(completion)); /* 返回值仅为目标地址，无需处理。 */
    (void)memset(request, 0, sizeof(*request)); /* 返回值仅为目标地址，无需处理。 */
    request->iov.iov_base = request->frame;
    request->iov.iov_len = sizeof(request->frame);
    request->msg.msg_iov = &request->iov;
    request->msg.msg_iovlen = 1u;

    receive_sqe = plx_uring_get_sqe(&state->ring);
    if (receive_sqe == NULL) {
        result = plx_uring_fail(state);
        goto out;
    }
    receive_sqe->opcode = IORING_OP_RECVMSG;
    receive_sqe->flags = use_timeout ? IOSQE_IO_LINK : 0u;
    receive_sqe->fd = plx->fd;
    receive_sqe->addr = (uint64_t)(uintptr_t)&request->msg;
    receive_sqe->len = 1u;
    receive_sqe->msg_flags = drain ? (MSG_TRUNC | MSG_DONTWAIT) : MSG_TRUNC;
    receive_sqe->user_data = PLX_URING_RECV;

    if (use_timeout) {
        request->timeout.tv_sec = (long long)(timeout_ms / 1000);
        request->timeout.tv_nsec = (long long)(timeout_ms % 1000) * 1000000LL;
        timeout_sqe = plx_uring_get_sqe(&state->ring);
        if (timeout_sqe == NULL) {
            result = plx_uring_fail(state);
            goto out;
        }
        timeout_sqe->opcode = IORING_OP_LINK_TIMEOUT;
        timeout_sqe->fd = -1;
        timeout_sqe->addr = (uint64_t)(uintptr_t)&request->timeout;
        timeout_sqe->len = 1u;
        timeout_sqe->user_data = PLX_URING_TIMEOUT;
    }

    result = plx_uring_submit(&state->ring);
    if (result != PLX_OK) {
        result = plx_uring_fail(state);
        goto out;
    }

    while (completed < expected) {
        result = plx_uring_wait_cqe(&state->ring, &completion);
        if (result != PLX_OK) {
            result = plx_uring_fail(state);
            goto out;
        }
        completed++;

        if (completion.user_data == PLX_URING_RECV && !receive_done) {
            receive_result = completion.res;
            receive_done = true;
        } else if (use_timeout && completion.user_data == PLX_URING_TIMEOUT &&
                   !timeout_done) {
            timeout_result = completion.res;
            timeout_done = true;
        } else {
            result = PLX_ERR_IO;
        }
    }

    if (result != PLX_OK || !receive_done ||
        (use_timeout && !timeout_done)) {
        result = plx_uring_fail(state);
        goto out;
    }

    if (receive_result >= 0) {
        *received = (ssize_t)receive_result;
        result = 1;
        goto out;
    }
    *received = -1;
    if (use_timeout && receive_result == -ECANCELED &&
        timeout_result == -ETIME) {
        result = 0;
        goto out;
    }
    if (!use_timeout && receive_result == -EAGAIN) {
        result = 0;
        goto out;
    }
    if (timeout_ms == 0 && receive_result == -EAGAIN) {
        result = 0;
        goto out;
    }
    result = PLX_ERR_IO;

out:
    return result;
}

/*
 * 功能：提交一批非阻塞 RECVMSG，回收全部完成结果并同步执行回调。
 * 入参 state：已初始化的 io_uring 后端状态。
 * 入参 plx：持有订阅 socket 的上下文。
 * 入参 limit：本次最多提交的接收请求数，内部上限为 PLX_URING_RECV_BATCH。
 * 出参 handled：本次实际处理的数据报数量。
 * 返回值：成功返回 PLX_OK；失败返回 PLX_ERR_* 负数。
 * 备注：所有请求都带 MSG_DONTWAIT，提交后在同一个 enter 批次内回收 CQE；
 *       队列为空时各请求以 EAGAIN 完成，不阻塞调用线程。
 */
static int plx_uring_receive_batch(plx_uring_state_t *state, plx_ctx_t *plx,
                                   uint32_t limit, uint32_t *handled)
{
    plx_uring_receive_request_t *request = NULL;
    struct io_uring_sqe *receive_sqe = NULL;
    struct io_uring_cqe completion;
    uint32_t submitted = 0u;
    uint32_t completed = 0u;
    uint32_t index = 0u;
    int handle_status = PLX_OK;
    int result = PLX_OK;

    if (handled == NULL) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    *handled = 0u;
    if (limit > PLX_URING_RECV_BATCH) {
        limit = PLX_URING_RECV_BATCH;
    }
    if (limit == 0u) {
        goto out;
    }
    (void)memset(&completion, 0, sizeof(completion)); /* 返回值仅为目标地址，无需处理。 */

    for (index = 0u; index < limit; index++) {
        request = &state->receive_batch[index];
        (void)memset(request, 0, sizeof(*request)); /* 返回值仅为目标地址，无需处理。 */
        request->iov.iov_base = request->frame;
        request->iov.iov_len = sizeof(request->frame);
        request->msg.msg_iov = &request->iov;
        request->msg.msg_iovlen = 1u;
        receive_sqe = plx_uring_get_sqe(&state->ring);
        if (receive_sqe == NULL) {
            result = plx_uring_fail(state);
            goto out;
        }
        receive_sqe->opcode = IORING_OP_RECVMSG;
        receive_sqe->fd = plx->fd;
        receive_sqe->addr = (uint64_t)(uintptr_t)&request->msg;
        receive_sqe->len = 1u;
        receive_sqe->msg_flags = MSG_TRUNC | MSG_DONTWAIT;
        receive_sqe->user_data = PLX_URING_RECV_BATCH_BASE + index;
        submitted++;
    }

    result = plx_uring_submit(&state->ring);
    if (result != PLX_OK) {
        result = plx_uring_fail(state);
        goto out;
    }

    for (completed = 0u; completed < submitted; completed++) {
        result = plx_uring_wait_cqe(&state->ring, &completion);
        if (result != PLX_OK) {
            result = plx_uring_fail(state);
            goto out;
        }
        if ((completion.user_data < PLX_URING_RECV_BATCH_BASE) ||
            (completion.user_data >=
             (PLX_URING_RECV_BATCH_BASE + (uint64_t)limit))) {
            result = plx_uring_fail(state);
            goto out;
        }
        index = (uint32_t)(completion.user_data - PLX_URING_RECV_BATCH_BASE);
        request = &state->receive_batch[index];
        if (completion.res < 0) {
            if ((completion.res == -EAGAIN) ||
                (completion.res == -EWOULDBLOCK)) {
                continue;
            }
            result = PLX_ERR_IO;
            goto out;
        }
        handle_status = plx_internal_handle_frame(plx, request->frame,
                                                 (size_t)completion.res);
        if (handle_status < 0) {
            result = handle_status;
            goto out;
        }
        (*handled)++;
    }

out:
    return result;
}

/*
 * 功能：等待数据报到达，批量接收并同步执行回调。
 * 入参 plx：已完成公共参数和订阅状态检查的上下文。
 * 入参 timeout_ms：大于 0 为有限等待，0 为立即检查，-1 为持续等待。
 * 返回值：处理一个及以上事件返回 1；超时返回 0；失败返回 PLX_ERR_* 负数。
 * 备注：首个数据报按调用方超时等待，随后用 MSG_DONTWAIT 把队列取干，
 *       单次调用最多处理 PLX_POLL_BATCH 个数据报，突发流量下减少提交与唤醒次数。
 */
int plx_backend_poll(plx_ctx_t *plx, int timeout_ms)
{
    plx_uring_state_t *state = plx->backend_state;
    ssize_t received = -1;
    uint32_t handled = 0u;
    uint32_t batch_handled = 0u;
    int handle_status = PLX_OK;
    int poll_status = PLX_OK;
    int result = PLX_OK;

    if (state->failed) {
        result = PLX_ERR_IO;
        goto out;
    }

    poll_status = plx_uring_receive_once(state, plx, timeout_ms, false,
                                         &received);
    if (poll_status < 0) {
        result = poll_status;
        goto out;
    }
    if (poll_status == 0) {
        result = 0;
        goto out;
    }
    handle_status = plx_internal_handle_frame(plx, state->receive.frame,
                                             (size_t)received);
    if (handle_status < 0) {
        result = handle_status;
        goto out;
    }
    handled = 1u;

    /* 队列取干：每批提交最多 8 个非阻塞 RECVMSG，队列空时立即停止。 */
    while (handled < PLX_POLL_BATCH) {
        batch_handled = 0u;
        poll_status = plx_uring_receive_batch(
            state, plx, (uint32_t)(PLX_POLL_BATCH - handled), &batch_handled);
        if (poll_status != PLX_OK) {
            result = poll_status;
            goto out;
        }
        if (batch_handled == 0u) {
            break;
        }
        handled += batch_handled;
    }
    result = 1;

out:
    return result;
}

#endif /* PLX_BACKEND == PLX_BACKEND_IO_URING */
