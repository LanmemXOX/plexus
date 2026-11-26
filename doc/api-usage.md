# Plexus API 使用说明

本文描述当前仓库**已经实现**的公共 API，覆盖 epoll 与 shared memory 两种后端。
示例按 [编码规范](coding-standards.md) 编写，并在本机实际编译运行通过
（验证日期 2026-11-26，Linux 6.8、GCC 15.2）。

## 1. 当前接口

```c
plx_ctx_t *plx_open(const plx_config_t *cfg);
void plx_close(plx_ctx_t *plx);
int plx_topic_init(plx_ctx_t *plx, const char *topic, size_t max_size);
int plx_pub(plx_ctx_t *plx, const char *topic, const void *data, size_t len);
plx_sub_id_t plx_subscribe(plx_ctx_t *plx, const char *pattern,
                           plx_cb_t cb, void *ud);
int plx_unsubscribe(plx_ctx_t *plx, plx_sub_id_t id);
int plx_poll(plx_ctx_t *plx, int timeout_ms);
```

约束：

- topic 非空，长度不超过 `PLX_MAX_TOPIC = 64`。
- payload 不超过 `PLX_MAX_PAYLOAD = 4096`。
- 每个上下文最多一个订阅。
- topic 只做完整字符串全等匹配。
- 回调及 `plx_msg_t` 中指针仅在本次同步回调期间有效。
- 回调内禁止 close、unsubscribe 和递归 poll。

### 1.1 上限

| 常量 | 值 | 含义 |
| --- | --- | --- |
| `PLX_MAX_TOPIC` | 64 | topic 最大字节数（不含结尾 NUL） |
| `PLX_MAX_PAYLOAD` | 4096 | 单次发布的 payload 最大字节数 |
| `PLX_SHM_MAX_SUBSCRIBERS` | 16 | 单个 topic ring 的固定订阅槽数量（shared memory 后端） |

### 1.2 主要类型

```c
typedef struct plx_ctx_s plx_ctx_t;    /* 不透明上下文 */
typedef int plx_sub_id_t;              /* 订阅 ID，当前成功时恒为 1 */

typedef struct plx_config_s {
    uint32_t size;                     /* 唯一字段，只用于 ABI 大小校验 */
} plx_config_t;

typedef struct plx_msg_s {
    const char *topic;                 /* 完整 topic，以 NUL 结尾 */
    const void *data;                  /* payload 起始地址；len 为 0 时指向帧尾 */
    size_t len;                        /* payload 字节数 */
} plx_msg_t;

typedef void (*plx_cb_t)(plx_msg_t *msg, void *user_data);
```

`plx_open` 接受 `NULL` 作为配置，表示使用默认行为；传入非 `NULL` 的
`plx_config_t` 时，`size` 必须等于 `sizeof(plx_config_t)`，否则直接返回 `NULL`。
该字段只做 ABI 大小校验，不改变 topic/payload 上限或后端选择。

### 1.3 错误码

| 错误码 | 值 | 含义 |
| --- | --- | --- |
| `PLX_OK` | 0 | 成功；`plx_pub` 返回它只表示本机发送/写入路径完成，不表示对端已执行回调 |
| `PLX_ERR_INVAL` | -1 | 参数非法：空指针、空 topic、topic 超长、payload 超长、`timeout_ms < -1`、`max_size == 0`、重复订阅，或 shared memory 下同一 topic 使用不同 `max_size` |
| `PLX_ERR_NOMEM` | -2 | 内存不足：上下文或端点缓存分配失败，或 shared memory 区域超过 `PLXD_MAX_ARENA_BYTES`（1 GiB） |
| `PLX_ERR_NOTFOUND` | -5 | 订阅 ID 或当前订阅不存在；shared memory 下对**未 init 的 topic** 发布或订阅 |
| `PLX_ERR_LIMIT` | -7 | 保留值，当前实现不会返回；内部路径或端点名称缓冲区不足实际返回 `PLX_ERR_IO` |
| `PLX_ERR_PROTO` | -9 | 协议错误：数据报或控制响应不符合帧格式；shared memory 下 ring 头校验失败 |
| `PLX_ERR_AGAIN` | -11 | 背压：epoll 下至少一个订阅端点接收队列满、本次未投递到该端点；shared memory 下 ring 满（最慢订阅者落后达到容量）或 16 个订阅槽已占满 |
| `PLX_ERR_IO` | -12 | 本机 socket、目录、事件后端、daemon 控制连接或 `mmap` 等系统操作失败；内部路径或端点名称超长也归入此项 |

除 `plx_poll` 的 `0` 表示超时外，其余接口返回负数均为失败。
`plx_open` 失败返回 `NULL`，`plx_close` 没有返回值。

shared memory 后端在通用含义之外还有以下专有语义：

- 对未执行 `plx_topic_init` 的 topic 发布或订阅，返回 `PLX_ERR_NOTFOUND`。
- ring 满（最慢订阅者游标落后达到容量）返回 `PLX_ERR_AGAIN`，
  调用方应稍后重试或降低速率。
- 同一 topic 用不同 `max_size` 重复初始化返回 `PLX_ERR_INVAL`。
- 16 个固定订阅槽全部占用后，新订阅返回 `PLX_ERR_AGAIN`。

## 2. 后端差异

| 接口 | epoll | shared memory |
|---|---|---|
| `plx_topic_init` | 空操作，保留统一调用流程 | 向 daemon 申请并映射固定区域 |
| `plx_pub` | 原有 AF_UNIX 数据面 | 直接写 daemon 分配的共享 ring |
| `plx_subscribe` | 创建本机 socket 端点并加入 epoll | 在已初始化 ring 注册固定订阅槽 |
| `plx_poll` | epoll + 批量接收 | 用户态 ring 检查 + futex 等待 |
| `plx_close` | 关闭端点和缓存 | 释放本地映射，不解除全局 arena |

shared memory 后端发布或订阅前，必须对同一 topic 成功执行 `plx_topic_init`，
否则返回 `PLX_ERR_NOTFOUND`。

## 3. 生命周期

```text
plx_open
  -> plx_topic_init（每个待使用 topic 一次）
  -> plx_subscribe（RX）或 plx_pub（TX）
  -> plx_poll（RX）
  -> plx_unsubscribe
  -> plx_close
```

shared memory 进程还需先运行 `plexusd`。
`plx_open` 本身不连接 daemon，首次 `plx_topic_init` 才发起控制请求。

## 4. plx_topic_init

```c
int plx_topic_init(plx_ctx_t *plx, const char *topic, size_t max_size);
```

`max_size` 是**该 topic 整个 ring 区域的总字节数**，不是 payload 大小。
它必须同时容纳 ring 头、16 个订阅槽和消息槽：

```text
minimum = sizeof(plx_shm_ring_t) + PLX_SHM_MIN_SLOTS * sizeof(plx_shm_slot_t)
        = 4288 + 2 * 4112 = 12512            （v3 布局的最小值）
```

daemon 把 `max_size` 按页向上取整后固定容量：

```text
region_size = round_up_to_page(max_size)
capacity    = (region_size - sizeof(plx_shm_ring_t)) / sizeof(plx_shm_slot_t)
```

因此 `12512` 名义值页对齐到 `16384`，只得到 **2 个槽**；
`65536` 得到 14 个槽；`1048576` 得到 253 个槽；`4194304` 得到 1018 个槽。
发布速率越高、订阅者越多，需要的槽越多；槽不足会频繁返回 `PLX_ERR_AGAIN`。

规则：

- 第一次申请决定区域，之后不动态扩容。
- 同一上下文重复初始化同一 topic，大小必须一致。
- 不同进程重复初始化由 daemon 幂等返回原区域，原始大小不同返回 `PLX_ERR_INVAL`。
- 区域小于最小值返回 `PLX_ERR_INVAL`，超过 1 GiB 返回 `PLX_ERR_NOMEM`。
- 全局 arena 或 topic 记录耗尽返回 `PLX_ERR_NOMEM`。
- daemon 不存在、协议失败或映射失败返回 `PLX_ERR_IO` / `PLX_ERR_PROTO`。

epoll 后端不分配共享内存，但 demo 仍调用此接口以保持同一代码流程。

示例（`topic_init_example.c`，实测退出码 0，输出 `topic demo.basic initialized with 65536 bytes`）：

```c
/*
 * 文件：topic_init_example.c
 * 创建日期：2026-11-26
 * 功能：演示为 topic 申请固定共享区域并在退出前释放上下文。
 * 历史：
 *   2026-11-26 创建，按项目编码规范编写。
 */

#include <plexus/plexus.h>

#include <stdio.h>

#define DEMO_TOPIC "demo.basic"
#define DEMO_TOPIC_SIZE (64u * 1024u)

/*
 * 功能：打开上下文，初始化 demo.basic 的固定区域后关闭。
 * 入参：无。
 * 返回值：0 表示成功；1 表示创建上下文或初始化区域失败。
 * 备注：shared memory 后端需要先运行 plexusd；epoll 后端此接口为空操作。
 */
int main(void)
{
    plx_ctx_t *ctx = NULL;
    int init_status = PLX_OK;
    int exit_status = 0;

    ctx = plx_open(NULL);
    if (ctx == NULL) {
        (void)fprintf(stderr, "plx_open failed\n"); /* 输出失败不影响流程。 */
        exit_status = 1;
        goto cleanup;
    }

    init_status = plx_topic_init(ctx, DEMO_TOPIC, DEMO_TOPIC_SIZE);
    if (init_status != PLX_OK) {
        (void)fprintf(stderr, "plx_topic_init failed: %d\n", init_status);
        /* 输出失败不影响退出状态。 */
        exit_status = 1;
        goto cleanup;
    }
    (void)printf("topic %s initialized with %u bytes\n",
                 DEMO_TOPIC, (unsigned int)DEMO_TOPIC_SIZE);
    /* 输出失败不影响结果。 */

cleanup:
    plx_close(ctx);
    ctx = NULL;
    return exit_status;
}
```

## 5. plx_pub

```c
int plx_pub(plx_ctx_t *plx, const char *topic, const void *data, size_t len);
```

一步发布原始字节，不创建 loan，也不返回消息句柄。

参数约束：

- `plx` 必须由 `plx_open` 创建。
- `topic` 非空且长度 1..64 字节，只做普通字符串全等匹配。
- `len <= PLX_MAX_PAYLOAD`。
- `data == NULL` 仅在 `len == 0` 时合法；0 字节 payload 仍会发布一条空消息。

shared memory 路径：

1. 查找当前上下文已初始化的 topic 映射（未 init 返回 `PLX_ERR_NOTFOUND`）。
2. 在固定容量内 CAS 预留槽位。
3. 只写 payload 和 payload 长度，topic 由固定 ring 标识。
4. release 提交 sequence。
5. 仅对已设置等待状态的活跃订阅者执行 futex 唤醒。

没有订阅者返回 `PLX_OK`，不写槽。
最慢订阅者落后达到 ring 容量时返回 `PLX_ERR_AGAIN`。
部分提交后唤醒失败可能返回 `PLX_ERR_IO`，重试是否会产生重复消息由业务决定。

epoll 路径要点：

- 发布端直接向匹配 topic 目录中的每个本机端点发送数据报，不经过 daemon。
- 发布端按 topic 目录缓存端点地址；缓存槽按需从 8 个动态翻倍。
- 每个槽注册 inotify 监听，监听不可用时回退到目录元数据比较；缓存命中时不再 `lstat`。
- 发送 socket 为非阻塞：某个端点返回 `EAGAIN`/`EWOULDBLOCK` 时该端点本次未收到数据、
  调用返回 `PLX_ERR_AGAIN`，其余端点继续尝试。
- 调用方稍后重试时**已成功的端点会重复收到同一条消息**
  （当前协议没有消息 ID、去重或 ACK），是否可接受由业务决定。
- `ENOENT`/`ECONNREFUSED` 被忽略，其他发送错误记为 `PLX_ERR_IO`。

示例片段（完整可运行程序见第 9 节 `publisher.c`）：

```c
static const uint8_t payload[] = {'h', 'e', 'l', 'l', 'o'};

init_status = plx_topic_init(ctx, "demo.basic", 64u * 1024u);
if (init_status != PLX_OK) {
    goto cleanup;
}
pub_status = plx_pub(ctx, "demo.basic", payload, sizeof(payload));
if (pub_status != PLX_OK) {          /* 含 PLX_ERR_AGAIN，按业务决定是否重试。 */
    goto cleanup;
}
```

## 6. plx_subscribe

```c
plx_sub_id_t plx_subscribe(plx_ctx_t *plx, const char *pattern,
                           plx_cb_t cb, void *ud);
```

为上下文注册一个订阅。`pattern` 是完整 topic 字符串，不是通配表达式。

参数约束：

- `plx` 非空。
- `cb` 非空。
- 当前上下文尚未订阅，重复订阅返回 `PLX_ERR_INVAL`。
- `pattern` 非空且长度 1..64 字节。
- `ud` 会原样传给回调，可为 `NULL`。

返回值：成功返回正数订阅 ID（当前实现恒为 `1`）；
失败返回 `PLX_ERR_INVAL`、`PLX_ERR_NOTFOUND`（shared memory 下 topic 未 init）、
`PLX_ERR_AGAIN`（订阅槽满）、`PLX_ERR_IO` 之一；
内部路径或端点名称超长同样返回 `PLX_ERR_IO`。

shared memory 后端要求 topic 已初始化。新订阅从当前写位置开始，不读取历史消息。
每个 ring 有 16 个固定订阅槽，槽满返回 `PLX_ERR_AGAIN`。
注册状态为 `FREE -> REGISTERING -> ACTIVE`，发布共享锁与注册独占锁共同避免初始游标竞态。

epoll 后端在 `plx_subscribe` 返回前已完成目录创建、`bind` 和后端订阅登记，
因此成功返回后发布端即可发现该端点；
端点位于 `/tmp/plx-<uid>/<topic-hash>/<pid>-<sequence>`。

示例（`subscribe_example.c`，实测退出码 0，输出 `subscribed`）：

```c
/*
 * 文件：subscribe_example.c
 * 创建日期：2026-11-26
 * 功能：演示初始化 topic 后订阅并退订。
 * 历史：
 *   2026-11-26 创建，按项目编码规范编写。
 */

#include <plexus/plexus.h>

#include <stdbool.h>
#include <stdio.h>

#define DEMO_TOPIC "demo.basic"
#define DEMO_TOPIC_SIZE (64u * 1024u)

/*
 * 功能：订阅回调占位，本示例不处理收到的消息。
 * 入参 message：本次收到的消息，可能为空。
 * 入参 user_data：订阅时传入的用户数据，可能为空。
 * 返回值：无。
 * 备注：真实业务应在此校验并处理消息，或转交接收队列。
 */
static void demo_handle_message(plx_msg_t *message, void *user_data)
{
    (void)message;   /* 示例不读取消息内容。 */
    (void)user_data; /* 示例不使用回调用户数据。 */
}

/*
 * 功能：初始化 demo.basic，订阅成功后立即退订并关闭上下文。
 * 入参：无。
 * 返回值：0 表示成功；1 表示创建上下文、初始化或订阅失败。
 * 备注：订阅成功后发布端才能发现本订阅。
 */
int main(void)
{
    plx_ctx_t *ctx = NULL;
    plx_sub_id_t sub_id = 0;
    int init_status = PLX_OK;
    int unsubscribe_status = PLX_OK;
    int exit_status = 0;
    bool subscribed = false;

    ctx = plx_open(NULL);
    if (ctx == NULL) {
        (void)fprintf(stderr, "plx_open failed\n"); /* 输出失败不影响流程。 */
        exit_status = 1;
        goto cleanup;
    }

    init_status = plx_topic_init(ctx, DEMO_TOPIC, DEMO_TOPIC_SIZE);
    if (init_status != PLX_OK) {
        (void)fprintf(stderr, "plx_topic_init failed: %d\n", init_status);
        /* 输出失败不影响退出状态。 */
        exit_status = 1;
        goto cleanup;
    }

    sub_id = plx_subscribe(ctx, DEMO_TOPIC, demo_handle_message, NULL);
    if (sub_id < 0) {
        (void)fprintf(stderr, "plx_subscribe failed: %d\n", sub_id);
        /* 输出失败不影响退出状态。 */
        exit_status = 1;
        goto cleanup;
    }
    subscribed = true;
    (void)printf("subscribed\n"); /* 输出失败不影响流程。 */

cleanup:
    if (subscribed) {
        unsubscribe_status = plx_unsubscribe(ctx, sub_id);
        if (unsubscribe_status != PLX_OK) {
            (void)fprintf(stderr, "plx_unsubscribe failed: %d\n",
                          unsubscribe_status); /* 输出失败不影响流程。 */
            exit_status = 1;
        }
    }
    plx_close(ctx);
    ctx = NULL;
    return exit_status;
}
```

## 7. plx_poll

```c
int plx_poll(plx_ctx_t *plx, int timeout_ms);
```

- 返回 1：处理至少一个事件。
- 返回 0：超时或本次非阻塞检查无事件。
- 返回负数：参数、协议或系统错误。
- `timeout_ms > 0`：有限等待。
- `timeout_ms == 0`：立即检查。
- `timeout_ms == -1`：持续等待；其他负数返回 `PLX_ERR_INVAL`。

shared memory 快路径只读 ring，回调直接引用共享 payload，topic 来自当前订阅上下文。
空 ring 先设置等待状态并再次检查 ring，再使用进程间共享 futex；
发布端只对等待中的订阅者递增 `wake_sequence` 并唤醒。
单次调用最多处理内部批量常量 `PLX_POLL_BATCH`（32）条，回调在调用线程逐条执行。

epoll 后端事件就绪后用 `recvmmsg` 把接收队列取干，
每次请求条数取「距离 32 条批量上限的剩余量」与 8 条中的较小值，
回调按到达顺序逐条执行；队列中还有数据时下一次调用立即返回。

需要特别注意：同一批中只要某一帧被 `plx_internal_handle_frame` 判定为协议错误
（返回负数），本次调用立即返回该错误码，**同批中已经 `recvmmsg` 出队、
尚未处理完的其余帧不再处理，也无法在后续调用中取回**（它们已离开 socket 队列）。
因此 `plx_poll` 返回负数后，调用方不应假设已收到的消息都被回调过。

同一上下文的 `plx_poll` 不得与其他线程的 `plx_unsubscribe` 或 `plx_close` 并发。
回调内禁止 `plx_poll`、`plx_unsubscribe` 和 `plx_close`。

典型接收循环（完整程序见第 9 节 `subscriber.c`）：

```c
while (state.done != true) {
    poll_status = plx_poll(ctx, 3000);
    if (poll_status < 0) {      /* 协议或系统错误 */
        exit_status = 1;
        break;
    }
    if (poll_status == 0) {     /* 3 s 内没有事件 */
        exit_status = 1;
        break;
    }
}
```

## 8. plx_unsubscribe 与 plx_close

```c
int plx_unsubscribe(plx_ctx_t *plx, plx_sub_id_t id);
void plx_close(plx_ctx_t *plx);
```

退订释放固定订阅槽，但 topic 映射仍保留给后续发布或重新订阅。
客户端不回收 topic 区域，也不 `shm_unlink` 全局 arena。

- `plx` 可以为 `NULL`，此时返回 `PLX_ERR_NOTFOUND`。
- `id` 必须是 `plx_subscribe` 返回的订阅 ID，当前实现要求 `id == 1`。
- 成功返回 `PLX_OK`。
- `plx` 为空、ID 无效或当前没有订阅返回 `PLX_ERR_NOTFOUND`。
- 后端清理或 `unlink` 失败返回 `PLX_ERR_IO`。

退订只有在后端清理成功后才清除公共订阅状态。
若取得独占锁或其他清理步骤失败，可使用相同上下文和订阅 ID 重试；
在退订成功前不能覆盖式重新订阅。

`plx_close` 会尽力退订，然后释放所有 topic 映射和 arena fd。
由于 `close` 没有返回值，持续系统调用失败时无法向调用者报告残留状态；
daemon 统一拥有全局区域，正常退出时解除 arena 名称。

## 9. 最小可运行示例

下面两个文件分别是最小发布端和订阅端。
发布端先 `plx_topic_init` 再发布 5 字节 `hello`，
订阅端先 `plx_topic_init` 再订阅、轮询并打印收到的 topic、长度和 payload。
两者都按 [编码规范](coding-standards.md) 编写：
文件头、集中声明、单一出口、返回值显式比较、资源清理。

### 9.1 `publisher.c`

```c
/*
 * 文件：publisher.c
 * 创建日期：2026-11-26
 * 功能：最小发布端，初始化 topic 后向 demo.basic 发布 5 字节 hello。
 * 历史：
 *   2026-11-26 创建，按项目编码规范编写。
 */

#include <plexus/plexus.h>

#include <stdint.h>
#include <stdio.h>

#define DEMO_TOPIC "demo.basic"
#define DEMO_TOPIC_SIZE (64u * 1024u)

/*
 * 功能：初始化 topic，发布一条 hello 消息并关闭上下文。
 * 入参：无。
 * 返回值：0 表示成功；1 表示创建上下文、初始化或发布失败。
 * 备注：没有订阅者时 plx_pub 也返回 PLX_OK。
 */
int main(void)
{
    static const uint8_t payload[] = {'h', 'e', 'l', 'l', 'o'};
    plx_ctx_t *ctx = NULL;
    int init_status = PLX_OK;
    int pub_status = PLX_OK;
    int exit_status = 0;

    ctx = plx_open(NULL);
    if (ctx == NULL) {
        (void)fprintf(stderr, "plx_open failed\n"); /* 输出失败不影响流程。 */
        exit_status = 1;
        goto cleanup;
    }

    init_status = plx_topic_init(ctx, DEMO_TOPIC, DEMO_TOPIC_SIZE);
    if (init_status != PLX_OK) {
        (void)fprintf(stderr, "plx_topic_init failed: %d\n", init_status);
        /* 输出失败不影响退出状态。 */
        exit_status = 1;
        goto cleanup;
    }

    pub_status = plx_pub(ctx, DEMO_TOPIC, payload, sizeof(payload));
    if (pub_status != PLX_OK) {
        (void)fprintf(stderr, "plx_pub failed: %d\n", pub_status);
        /* 输出失败不影响退出状态。 */
        exit_status = 1;
        goto cleanup;
    }

    (void)printf("published %zu bytes\n", sizeof(payload)); /* 输出失败不影响流程。 */

cleanup:
    plx_close(ctx);
    ctx = NULL;
    return exit_status;
}
```

### 9.2 `subscriber.c`

```c
/*
 * 文件：subscriber.c
 * 创建日期：2026-11-26
 * 功能：最小订阅端，初始化 topic、订阅并校验收到的 hello。
 * 历史：
 *   2026-11-26 创建，按项目编码规范编写。
 */

#include <plexus/plexus.h>

#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>

#define DEMO_TOPIC "demo.basic"
#define DEMO_TOPIC_SIZE (64u * 1024u)

/* 示例回调与主流程共享的接收状态。 */
typedef struct demo_state_s {
    bool done;  /* 已收到一条消息。 */
    bool valid; /* 消息 topic 与 payload 均符合预期。 */
} demo_state_t;

/*
 * 功能：校验收到的消息，并记录接收结果。
 * 入参 message：本次收到的消息，可能为空。
 * 入参 user_data：指向 demo_state_t 的接收状态，不得为空。
 * 返回值：无。
 * 备注：回调在 plx_poll 调用线程中执行，message 仅在本次回调内有效。
 */
static void demo_handle_message(plx_msg_t *message, void *user_data)
{
    static const uint8_t expected[] = {'h', 'e', 'l', 'l', 'o'};
    demo_state_t *state = NULL;
    int topic_status = 0;
    int data_status = 0;

    if (user_data == NULL) {
        goto out;
    }
    state = (demo_state_t *)user_data;
    state->done = true;
    if ((message == NULL) || (message->topic == NULL)) {
        state->valid = false;
        goto out;
    }
    (void)printf("recv topic=%s len=%zu\n", message->topic, message->len);
    /* 输出失败不影响校验结果。 */
    if (message->len != sizeof(expected)) {
        state->valid = false;
        goto out;
    }
    if (message->data == NULL) {
        state->valid = false;
        goto out;
    }
    topic_status = strcmp(message->topic, DEMO_TOPIC);
    data_status = memcmp(message->data, expected, sizeof(expected));
    state->valid = (topic_status == 0) && (data_status == 0);
    if (state->valid) {
        /* payload 不保证以 NUL 结尾，必须带上长度打印。 */
        (void)printf("data=%.*s\n", (int)message->len,
                     (const char *)message->data);
        /* 输出失败不影响校验结果。 */
    }

out:
    return;
}

/*
 * 功能：初始化 topic、订阅、轮询接收一条 hello 消息并校验内容。
 * 入参：无。
 * 返回值：0 表示收到且校验通过；1 表示创建、初始化、订阅、轮询或校验失败。
 * 备注：plx_poll 超时为 3 s；plx_close 会自动退订。
 */
int main(void)
{
    demo_state_t state;
    plx_ctx_t *ctx = NULL;
    plx_sub_id_t sub_id = 0;
    int init_status = PLX_OK;
    int poll_status = PLX_OK;
    int unsubscribe_status = PLX_OK;
    int exit_status = 0;
    bool subscribed = false;

    (void)memset(&state, 0, sizeof(state)); /* 返回值仅为目标地址，无需检查。 */

    ctx = plx_open(NULL);
    if (ctx == NULL) {
        (void)fprintf(stderr, "plx_open failed\n"); /* 输出失败不影响流程。 */
        exit_status = 1;
        goto cleanup;
    }

    init_status = plx_topic_init(ctx, DEMO_TOPIC, DEMO_TOPIC_SIZE);
    if (init_status != PLX_OK) {
        (void)fprintf(stderr, "plx_topic_init failed: %d\n", init_status);
        /* 输出失败不影响退出状态。 */
        exit_status = 1;
        goto cleanup;
    }

    sub_id = plx_subscribe(ctx, DEMO_TOPIC, demo_handle_message, &state);
    if (sub_id < 0) {
        (void)fprintf(stderr, "plx_subscribe failed: %d\n", sub_id);
        /* 输出失败不影响退出状态。 */
        exit_status = 1;
        goto cleanup;
    }
    subscribed = true;
    (void)printf("subscribed\n"); /* 输出失败不影响流程。 */

    while (state.done != true) {
        poll_status = plx_poll(ctx, 3000);
        if (poll_status < 0) {
            (void)fprintf(stderr, "plx_poll failed: %d\n", poll_status);
            /* 输出失败不影响退出状态。 */
            exit_status = 1;
            break;
        }
        if (poll_status == 0) {
            (void)fprintf(stderr, "plx_poll timeout\n");
            /* 输出失败不影响退出状态。 */
            exit_status = 1;
            break;
        }
    }
    if ((state.done != true) || (state.valid != true)) {
        exit_status = 1;
    }

cleanup:
    if (subscribed) {
        unsubscribe_status = plx_unsubscribe(ctx, sub_id);
        if (unsubscribe_status != PLX_OK) {
            (void)fprintf(stderr, "plx_unsubscribe failed: %d\n",
                          unsubscribe_status); /* 输出失败不影响流程。 */
            exit_status = 1;
        }
    }
    plx_close(ctx);
    ctx = NULL;
    return exit_status;
}
```

### 9.3 编译与运行

```sh
make debug

cc -Iinc -std=c11 -D_POSIX_C_SOURCE=200809L \
   subscriber.c -Lbuild/lib -lplexus -o subscriber
cc -Iinc -std=c11 -D_POSIX_C_SOURCE=200809L \
   publisher.c -Lbuild/lib -lplexus -o publisher
```

epoll 后端直接运行：

```sh
LD_LIBRARY_PATH=build/lib ./subscriber
# 另一个终端
LD_LIBRARY_PATH=build/lib ./publisher
```

shared memory 后端先构建并启动 daemon，再运行两端：

```sh
make clean && make debug CPPFLAGS="-DPLX_BACKEND=PLX_BACKEND_IO_URING"
build/bin/plexusd &
LD_LIBRARY_PATH=build/lib ./subscriber
# 另一个终端
LD_LIBRARY_PATH=build/lib ./publisher
```

两个后端下订阅端都应输出：

```text
subscribed
recv topic=demo.basic len=5
data=hello
```

发布端输出 `published 5 bytes`，两个进程都正常退出（退出码 0）。

## 10. 使用建议与常见错误

- **先订阅，后发布**：当前没有历史消息缓存。发布早于订阅完成时，数据不会补投；
  shared memory 的新订阅从当前写位置开始。
- **shared memory 必须先 init**：发布端和订阅端都要对同一 topic 调用 `plx_topic_init`，
  且 `max_size` 一致；未 init 返回 `PLX_ERR_NOTFOUND`，大小不一致返回 `PLX_ERR_INVAL`。
- **`max_size` 不是 payload 大小**：它是整个 ring 区域字节数，最小值 12512；
  按 `(round_up_page(max_size) - 4288) / 4112` 算槽数，槽太少会频繁 `PLX_ERR_AGAIN`。
- **检查每个返回值**：不要把 `plx_pub` 的 `PLX_OK` 理解成对端已收到；
  它只表示本机发送或写入路径没有报错，当前没有 ACK。
- **处理 PLX_ERR_AGAIN**：epoll 下表示至少一个端点队列满、部分端点可能已成功，
  重试会让已成功的端点收到重复消息；shared memory 下表示 ring 满或订阅槽满。
  通常应稍后重试或降速，并按业务确认能否接受重复。
- **不要持有消息指针**：`plx_msg_t` 的 `topic`、`data` 只在本次回调内有效；
  需要保留时请自行复制。
- **持续接收要循环 poll**：一次 `plx_poll` 最多处理 `PLX_POLL_BATCH`（当前 32）个事件，
  队列中还有数据时下一次调用立即返回。
- **一个上下文一个订阅**：重复调用 `plx_subscribe` 返回 `PLX_ERR_INVAL`。
  需要多个 topic 时创建多个上下文。
- **topic 是精确匹配**：没有通配符、前缀、正则或大小写折叠；
  `demo.basic` 与 `demo.Basic` 是两个 topic。
- **回调里不要执行重入或生命周期操作**：回调在 `plx_poll` 调用线程中同步执行；
  不要调用 `plx_close()`、`plx_unsubscribe()` 或递归 `plx_poll()`，
  应在回调中设置标志，待 `plx_poll()` 返回后再处理。
  详见 [known-limitations.md](known-limitations.md)。
- **正常清理**：显式 `plx_unsubscribe` 或直接 `plx_close` 都可以；
  epoll 后端异常崩溃（尤其 `SIGKILL`）可能遗留 `/tmp/plx-<uid>/...` 端点文件，
  而这些死端点会拖慢该 topic 的后续发布，
  详见 [known-limitations.md](known-limitations.md) 的死端点条目。
- **单线程使用**：当前实现没有内部锁，建议一个上下文只在一个线程中使用。

## 11. demo

`procTX` 与 `procRX` 都执行：

```c
plx_topic_init(plx, "demo.basic", 64u * 1024u);
```

运行：

```sh
make clean && make debug CPPFLAGS="-DPLX_BACKEND=PLX_BACKEND_IO_URING"
sh script/run_demo.sh
```

脚本启动 daemon、RX、TX，并校验完整 topic、五字节长度和 `hello` 内容。
业务数据始终只在 daemon 分配的共享区域中传递。
epoll 后端去掉 `CPPFLAGS` 后同样运行。

更完整的实现边界见 [development-guide.md](development-guide.md)、
[known-limitations.md](known-limitations.md) 与 [README.md](../README.md)。
