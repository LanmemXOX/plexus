# Plexus API 使用说明

本文描述 Plexus v0.3.1（协议 v13）已经实现的公共 API。数据面只有共享内存后端：plexusd 是
全局 arena 的唯一分配者，库里直接读写固定 topic ring。
示例按 [编码规范](coding-standards.md) 编写，并在本机实际编译运行通过
（最新验证日期 2026-12-28，见 [验证记录](verification.md)）。

## 1. 当前接口

```c
plx_ctx_t *plx_open(const plx_config_t *cfg);
void plx_close(plx_ctx_t *plx);
int plx_topic_init(plx_ctx_t *plx, const char *topic, size_t max_size);
int plx_pub(plx_ctx_t *plx, const char *topic, const void *data, size_t len);
int plx_topic_stats(plx_ctx_t *plx, const char *topic,
                    plx_topic_stats_t *stats);
plx_sub_id_t plx_subscribe(plx_ctx_t *plx, const char *pattern,
                           plx_cb_t cb, void *ud);
int plx_unsubscribe(plx_ctx_t *plx, plx_sub_id_t id);
int plx_poll(plx_ctx_t *plx, int timeout_ms);
```

约束：

- topic 非空，长度不超过 `PLX_MAX_TOPIC = 64`。
- payload 不超过 `PLX_MAX_PAYLOAD = 4096`。
- 同一上下文可以有多个订阅；每个订阅返回唯一 ID。
- topic 只做完整字符串全等匹配。
- 回调及 `plx_msg_t` 中指针仅在本次同步回调期间有效。
- 回调内禁止 close 和 unsubscribe；回调内重入 poll 返回 `PLX_ERR_BUSY`。

公开版本宏：

```c
#define PLX_VERSION_MAJOR 0u
#define PLX_VERSION_MINOR 3u
#define PLX_VERSION_PATCH 1u
#define PLX_VERSION_STRING "0.3.1"
```

### 1.1 上限

| 常量 | 值 | 含义 |
| --- | --- | --- |
| `PLX_MAX_TOPIC` | 64 | topic 最大字节数（不含结尾 NUL） |
| `PLX_MAX_PAYLOAD` | 4096 | 单次发布的 payload 最大字节数 |
| `PLX_MAX_SUBSCRIPTIONS` | 64 | 单进程单上下文的订阅数上限（内部常量，协议 v12 起不再有共享订阅槽位上限） |

### 1.2 主要类型

```c
typedef struct plx_ctx_s plx_ctx_t;    /* 不透明上下文 */
typedef int plx_sub_id_t;              /* 订阅 ID，成功时为正数且上下文内唯一 */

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
| `PLX_ERR_INVAL` | -1 | 参数非法：空指针、空 topic、topic 超长、payload 超长、`timeout_ms < -1`、`max_size == 0`，或同一 topic 使用不同 `max_size` |
| `PLX_ERR_NOMEM` | -2 | 内存不足：上下文分配失败，或 topic 区域超过 `PLXD_MAX_ARENA_BYTES`（1 GiB），或全局 arena / topic 记录耗尽 |
| `PLX_ERR_NOTFOUND` | -5 | 订阅 ID 或当前订阅不存在；对**未 init 的 topic** 发布或订阅 |
| `PLX_ERR_LIMIT` | -7 | 上下文订阅数量超过内部上限 |
| `PLX_ERR_PROTO` | -9 | 协议错误：控制响应不符合帧格式，或 ring 头校验失败 |
| `PLX_ERR_BUSY` | -11 | 资源暂时不可用：发布时没有可覆盖的槽（其余槽被暂停/未回收写者独占，或只剩最后一个已提交样本）；`plx_poll` 重入或并发调用。订阅路径不再占用共享槽位，不会返回。`PLX_ERR_AGAIN` 是 deprecated alias |
| `PLX_ERR_IO` | -12 | daemon 控制连接、映射或 `mmap` 等系统操作失败 |

除 `plx_poll` 的 `0` 表示超时外，其余接口返回负数均为失败。
`plx_open` 失败返回 `NULL`，`plx_close` 没有返回值。

本后端在通用含义之外还有以下专有语义：

- 对未执行 `plx_topic_init` 的 topic 发布或订阅，返回 `PLX_ERR_NOTFOUND`。
- 发布路径不因订阅者慢而返回 busy；订阅者只取最新可读值。
- 同一 topic 用不同 `max_size` 重复初始化返回 `PLX_ERR_INVAL`。
- 协议 v12 起订阅不再申请共享槽位，单 topic 订阅数没有固定上限；超过单上下文 64 个订阅返回 `PLX_ERR_LIMIT`。

## 2. 初始化与背压

发布或订阅前，必须对同一 topic 成功执行 `plx_topic_init`，否则返回
`PLX_ERR_NOTFOUND`。同一 topic 在不同进程中重复初始化时，daemon 幂等返回原区域；
原始大小不一致返回 `PLX_ERR_INVAL`。

发布路径不再按最慢订阅者游标做背压：无论有没有订阅者，`plx_pub` 都写入
ring。订阅者下一次 `plx_poll` 只取当前最新可读值，允许跳过中间消息。
发布只在没有可覆盖的槽位时返回 `PLX_ERR_BUSY`（协议 v13 固定 4 槽：除 active 槽外的 3 个槽均被暂停/未回收写者占用，重试耗尽）；订阅路径不再占用共享槽位。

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
它必须同时容纳 ring 头和固定 4 个 SeqLock 消息槽（协议 v13：`sizeof(plx_shm_ring_t)=448 B`，`sizeof(plx_shm_slot_t)=4160 B`，payload 64 B 对齐，不再包含订阅槽）：

```text
minimum = sizeof(plx_shm_ring_t) + PLX_SHM_SLOT_COUNT * sizeof(plx_shm_slot_t)
        = 448 + 4 * 4160 = 17088            （v13 布局的最小值）
```

daemon 把 `max_size` 按页向上取整，容量固定为 4：

```text
region_size = round_up_to_page(max_size)
capacity    = PLX_SHM_SLOT_COUNT  /* 固定 4 槽 */
```

因此 `17088` 名义值在 4 KiB 页下对齐到 `20480`，仍为 **4 个槽**；传入更大的 `max_size`（如 `65536`）不会增加槽数，但同一 topic 的重复初始化仍必须传入相同原始 `max_size`。

规则：

- 第一次申请决定区域，之后不动态扩容。
- 同一上下文重复初始化同一 topic，大小必须一致。
- 不同进程重复初始化由 daemon 幂等返回原区域，原始大小不同返回 `PLX_ERR_INVAL`。
- 区域小于最小值返回 `PLX_ERR_INVAL`，超过 1 GiB 返回 `PLX_ERR_NOMEM`。
- 全局 arena 或 topic 记录耗尽返回 `PLX_ERR_NOMEM`。
- daemon 不存在、协议失败或映射失败返回 `PLX_ERR_IO` / `PLX_ERR_PROTO`。

所有发布端与订阅端都必须调用此接口，区域由 daemon 统一分配。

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
 * 备注：运行前必须先启动 plexusd，区域由 daemon 分配。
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
2. 读取 `ctrl`，CAS 抢占一个非 active 且 `owner == 0` 的空闲槽（协议 v13 固定 4 槽）。
3. 奇数 `seq` 先归一偶数再递增为奇数，写入 `version`、`payload_len` 与 `payload`（release）。
4. 递增 `seq` 为偶数提交槽位，CAS 清 `owner` 并仅在 `version > active_ver` 时切换 `active_idx`，更新 `pub_seq` / `wake_seq`。
5. 通知步骤：
   - 默认 `direct` 模式：`seq_cst` 递增 `doorbell` 后读取 `armed`，仅在 `armed == 1` 时交换清零并直接 `FUTEX_WAKE(INT_MAX)`；
   - daemon 合并模式（`PLXD_NOTIFY_MODE=adaptive|immediate|spin|timed`）：递增 `doorbell` 并置 `dirty`，不调用 futex，由 daemon 扫描唤醒。

没有订阅者也返回 `PLX_OK` 并写入 ring；只有在其余 3 个非 active 槽均被占用且重试耗尽时才返回 `PLX_ERR_BUSY`。订阅者只取最新值，不保证逐条收到。

示例片段（完整可运行程序见第 9 节 `publisher.c`）：

```c
static const uint8_t payload[] = {'h', 'e', 'l', 'l', 'o'};

init_status = plx_topic_init(ctx, "demo.basic", 64u * 1024u);
if (init_status != PLX_OK) {
    goto cleanup;
}
pub_status = plx_pub(ctx, "demo.basic", payload, sizeof(payload));
if (pub_status != PLX_OK) {          /* 参数错误、无可用槽位或控制面失效。 */
    goto cleanup;
}
```

## 5.1 plx_topic_stats

```c
int plx_topic_stats(plx_ctx_t *plx, const char *topic,
                    plx_topic_stats_t *stats);
```

读取已初始化 topic 的累计统计。`stats->size` 必须等于
`sizeof(plx_topic_stats_t)`。

```c
plx_topic_stats_t stats;
stats.size = sizeof(stats);
if (plx_topic_stats(ctx, "demo.basic", &stats) == PLX_OK) {
    /* publishes: 累计发布数
     * notifications: daemon 实际观察 dirty 且存在等待者的次数
     * wakes: 实际 FUTEX_WAKE 调用次数
     * waiters: 当前等待者数量 */
}
```

最新值语义下 `notifications` 通常远小于 `publishes`，差值反映 daemon 的合并效果。
统计只用于观测，不进入发布或接收热路径。

## 6. plx_subscribe

```c
plx_sub_id_t plx_subscribe(plx_ctx_t *plx, const char *pattern,
                           plx_cb_t cb, void *ud);
```

为上下文注册一个订阅。`pattern` 是完整 topic 字符串，不是通配表达式。
同一上下文可以多次调用，每次注册一个独立订阅。

参数约束：

- `plx` 非空。
- `cb` 非空。
- `pattern` 非空且长度 1..64 字节。
- `ud` 会原样传给回调，可为 `NULL`。
- 同一上下文订阅数量超过内部上限返回 `PLX_ERR_LIMIT`。

返回值：成功返回正数订阅 ID，上下文内唯一；
失败返回 `PLX_ERR_INVAL`、`PLX_ERR_NOTFOUND`（topic 未 init）、
`PLX_ERR_LIMIT` 或 `PLX_ERR_IO` 之一。

订阅要求 topic 已初始化。新订阅从当前已提交位置开始，不读取历史消息。
协议 v12 起订阅不再申请共享槽位：单 topic 订阅数没有固定上限，失败只可能来自
参数、未初始化 topic 或单上下文 64 个订阅的内部上限；读游标保存在进程本地。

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

接收快路径读取 `pub_seq` 与 `ctrl.active_idx` 指向的槽位，按 SeqLock（`seq1` 为偶数且 `version > cursor`）复制 payload 到本地缓冲（默认 `memcpy`，可选 `-DPLX_STRICT_ATOMIC_COPY` 64 位原子字拷贝），acquire fence 后二次校验 `seq1 == seq2`；回调拿到的是仅在本次回调内有效的本地副本，topic 来自当前订阅上下文。
空 ring 时订阅者先在每个去重 topic 的等待位图上置本连接的 bit 并置 `armed = 1`（`seq_cst`），复查 `doorbell` 与全部订阅，然后等待 topic 级 `doorbell`；多 topic 使用 `futex_waitv`。默认 `direct` 模式下由发布者检测到 `armed == 1` 后直接执行 `FUTEX_WAKE(INT_MAX)`；若通过 `PLXD_NOTIFY_MODE=adaptive|immediate|spin|timed` 切回 daemon 合并模式，则由 daemon 在 dirty 且存在等待者时唤醒。
单次调用最多处理内部批量常量 `PLX_POLL_BATCH`（32）条，回调在调用线程逐条执行。

同一上下文的 `plx_poll` 不得与其他线程的 `plx_unsubscribe` 或 `plx_close` 并发；
重入或并发 `plx_poll` 返回 `PLX_ERR_BUSY`。回调内禁止 `plx_unsubscribe` 和 `plx_close`。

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

退订释放该订阅的本地游标绑定，但 topic 映射仍保留给后续发布或重新订阅。
客户端不回收 topic 区域，也不 `shm_unlink` 全局 arena。

- `plx` 可以为 `NULL`，此时返回 `PLX_ERR_NOTFOUND`。
- `id` 必须是 `plx_subscribe` 返回的任一有效订阅 ID。
- 成功返回 `PLX_OK`。
- `plx` 为空或 ID 无效返回 `PLX_ERR_NOTFOUND`。
- 后端状态异常返回 `PLX_ERR_NOTFOUND` 或 `PLX_ERR_IO`。

退订只有在后端清理成功后才从公共订阅列表移除；失败时可使用相同订阅 ID 重试。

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
 * 备注：没有订阅者时 plx_pub 也返回 PLX_OK，并写入 ring。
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

先启动 daemon，再运行两端：

```sh
build/bin/plexusd &
LD_LIBRARY_PATH=build/lib ./subscriber
# 另一个终端
LD_LIBRARY_PATH=build/lib ./publisher
```

订阅端应输出：

```text
subscribed
recv topic=demo.basic len=5
data=hello
```

发布端输出 `published 5 bytes`，两个进程都正常退出（退出码 0）。

## 10. 使用建议与常见错误

- **先订阅，后发布**：当前没有历史消息缓存。发布早于订阅完成时，数据不会补投；
  新订阅从当前已提交位置开始。
- **发布和订阅前必须 init**：两端都要对同一 topic 调用 `plx_topic_init`，
  且 `max_size` 一致；未 init 返回 `PLX_ERR_NOTFOUND`，大小不一致返回 `PLX_ERR_INVAL`。
- **`max_size` 不是 payload 大小**：它是整个 ring 区域字节数，协议 v13 最小 17088（4 KiB 页对齐 20480），容量固定为 4 个 SeqLock 槽。
- **检查每个返回值**：不要把 `plx_pub` 的 `PLX_OK` 理解成对端已收到；
  它只表示本机发送或写入路径没有报错，当前没有 ACK。
- **PLX_ERR_BUSY**：订阅路径不再返回；发布路径在其余 3 个非 active 槽均被暂停或未回收写者占用、重试耗尽时返回，调用方可稍后重试；`plx_poll` 在回调内重入或与其他线程
  并发调用时也返回该错误。旧名 `PLX_ERR_AGAIN` 保留为 deprecated alias。
- **控制面失败**：控制 socket 的 I/O 或协议错误会让上下文失效并清空连接 ID，
  此后 `plx_topic_init` / `plx_pub` / `plx_subscribe` / `plx_poll` / `plx_topic_stats`
  一律返回 `PLX_ERR_PROTO`，必须 `plx_close` 后重新 `plx_open`；旧映射不得继续使用。
- **最新值语义**：`plx_poll` 只交付当前最新可读消息，不逐条补发，也不记录 gap；
  需要逐条可靠接收时应使用后续 set/get 接口。
- **不要持有消息指针**：`plx_msg_t` 的 `topic`、`data` 只在本次回调内有效；
  需要保留时请自行复制。
- **持续接收要循环 poll**：一次 `plx_poll` 最多处理 `PLX_POLL_BATCH`（当前 32）个事件，
  队列中还有数据时下一次调用立即返回。
- **一个上下文可以有多个订阅**：每次 `plx_subscribe` 返回唯一 ID，
  `plx_unsubscribe` 按 ID 移除；一个进程只应创建一个上下文。
- **topic 是精确匹配**：没有通配符、前缀、正则或大小写折叠；
  `demo.basic` 与 `demo.Basic` 是两个 topic。
- **回调里不要执行重入或生命周期操作**：回调在 `plx_poll` 调用线程中同步执行；
  回调内调用 `plx_poll()` 会被原子 guard 拒绝并返回 `PLX_ERR_BUSY`；
  也不要在其他线程并发调用 `plx_poll()`，应改为单线程轮询或在回调中设置标志。
  详见 [known-limitations.md](known-limitations.md)。
- **正常清理**：显式 `plx_unsubscribe` 或直接 `plx_close` 都可以。
  客户端不回收 topic 区域；协议 v12 起异常退出不会遗留共享订阅状态，等待位由 daemon 在断连时清除，
  崩溃写者占用的槽同样在断连时回收，详见 [known-limitations.md](known-limitations.md)。
- **单线程使用**：当前实现没有内部锁，建议一个上下文只在一个线程中使用。

## 11. demo

`procTX` 与 `procRX` 都对两个 topic 执行：

```c
plx_topic_init(plx, "demo.basic", 64u * 1024u);
plx_topic_init(plx, "demo.second", 64u * 1024u);
```

`procRX` 在单个上下文中订阅两个 topic，`procTX` 分别发布 `hello` 和 `world`。

运行：

```sh
make clean && make debug
sh script/run_demo.sh
```

脚本启动 daemon、RX、TX，并校验两个 topic 的完整 topic、五字节长度和 payload。
业务数据始终只在 daemon 分配的共享区域中传递。

更完整的实现边界见 [development-guide.md](development-guide.md)、
[known-limitations.md](known-limitations.md) 与 [README.md](../README.md)。
