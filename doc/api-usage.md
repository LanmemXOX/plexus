# Plexus API 使用说明

本文描述 Plexus v0.32.0（协议 v29）已经实现的公共 API。`plx_pub` 直接读写共享 ring。`plx_set` 由 daemon 跟踪每次投递。
示例按 [编码规范](coding-standards.md) 编写；实际编译与运行记录见 [验证记录](verification.md)。

## 1. 当前接口

```c
plx_ctx_t *plx_open(const plx_config_t *cfg);
void plx_close(plx_ctx_t *plx);
plx_sub_id_t plx_sub(plx_ctx_t *plx, const char *pattern, plx_cb_t cb, void *ud);
typedef void (*plx_timer_cb_t)(plx_ctx_t *ctx, void *ud);
plx_timer_id_t plx_timer(plx_ctx_t *plx, int period_ms, plx_timer_cb_t cb, void *ud);
plx_timer_id_t plx_delay(plx_ctx_t *plx, int delay_ms, plx_timer_cb_t cb, void *ud);
int plx_timer_cancel(plx_ctx_t *plx, plx_timer_id_t id);
int plx_run(plx_ctx_t *plx);
int plx_stop(plx_ctx_t *plx);
int plx_topic_init_small(plx_ctx_t *plx, const char *topic, size_t payload_limit);
int plx_topic_targets(plx_ctx_t *plx, const char *topic);
int plx_topic_init(plx_ctx_t *plx, const char *topic, size_t max_size);
int plx_pub(plx_ctx_t *plx, const char *topic, const void *data, size_t len);
int plx_set(plx_ctx_t *plx, const char *topic, const void *data, size_t len, int timeout_ms);
int plx_set_wait(plx_ctx_t *plx, const char *topic, int timeout_ms);
int plx_topic_stats(plx_ctx_t *plx, const char *topic,
                    plx_topic_stats_t *stats);
int plx_snapshot(plx_ctx_t *plx, const char *topic, void *data, size_t capacity,
                 plx_snapshot_t *info);
plx_sub_id_t plx_subscribe(plx_ctx_t *plx, const char *pattern,
                           plx_cb_t cb, void *ud);
int plx_unsubscribe(plx_ctx_t *plx, plx_sub_id_t id);
int plx_poll(plx_ctx_t *plx, int timeout_ms);
```

约束：

- topic 非空，长度不超过 `PLX_MAX_TOPIC = 64`。
- 常规 payload 不超过 `PLX_MAX_PAYLOAD = 4096`。大对象和跨机边界见第 4 节。
- 同一上下文可以有多个订阅；每个订阅返回唯一 ID。
- 无星号时匹配完整字符串，星号可跨斜杠。
- 回调及 `plx_msg_t` 中指针仅在本次同步回调期间有效。
- 回调内禁止 close 和 unsubscribe；回调内重入 poll 返回 `PLX_ERR_BUSY`。

公开版本宏：

```c
#define PLX_VERSION_MAJOR 0u
#define PLX_VERSION_MINOR 32u
#define PLX_VERSION_PATCH 0u
#define PLX_VERSION_STRING "0.32.0"
```

### 1.1 上限

| 常量 | 值 | 含义 |
| --- | --- | --- |
| `PLX_MAX_TOPIC` | 64 | topic 最大字节数（不含结尾 NUL） |
| `PLX_MAX_PAYLOAD` | 4096 | 普通 topic 的 payload 最大字节数 |
| `PLX_MAX_SUBSCRIPTIONS` | 64 | 单个上下文的订阅数上限（内部常量，协议 v12 起不再有共享订阅槽位上限） |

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
    uint32_t kind, remote;
    uint64_t version, source_version, stamp_ns, age_ns, delivery_id;
} plx_msg_t;

typedef void (*plx_cb_t)(plx_msg_t *msg, void *user_data);
```

`plx_open` 接受 `NULL` 作为配置，表示使用默认行为；传入非 `NULL` 的
`plx_config_t` 时，`size` 必须等于 `sizeof(plx_config_t)`，否则直接返回 `NULL`。
该字段只做 ABI 大小校验，不改变 topic/payload 上限或后端选择。

`kind` 为 `PLX_MSG_PUB` 或 `PLX_MSG_SET`，`remote` 表示是否来自远端。PUB 回调中的本地版本、源版本、写入本机的单调时钟时间和估算年龄均对应这一次读取。镜像年龄不含传输时间。SET 只提供本机投递编号 `delivery_id`，时间和版本字段为零。应用需要精确采集时刻时仍应在业务载荷中携带。

### 1.3 错误码

| 错误码 | 值 | 含义 |
| --- | --- | --- |
| `PLX_OK` | 0 | 成功；`plx_pub` 返回它只表示本机发送/写入路径完成，不表示对端已执行回调 |
| `PLX_ERR_INVAL` | -1 | 参数非法：空指针、空 topic、topic 超长、payload 超长、`plx_poll` 的 `timeout_ms < -1`、SET 等待参数为负、`max_size == 0`，或同一 topic 使用不同 `max_size` |
| `PLX_ERR_NOMEM` | -2 | 内存不足：上下文分配失败，或 topic 区域超过 `PLXD_MAX_ARENA_BYTES`（1 GiB），或全局 arena / topic 记录耗尽 |
| `PLX_ERR_NOTFOUND` | -5 | 订阅或定时器 ID 不存在，查询的映射或样本不存在 |
| `PLX_ERR_LIMIT` | -7 | 上下文订阅数量超过内部上限 |
| `PLX_ERR_PROTO` | -9 | 协议错误：控制响应不符合帧格式，或 ring 头校验失败 |
| `PLX_ERR_BUSY` | -11 | 资源暂时不可用：发布时没有可覆盖的槽（其余槽被暂停/未回收写者独占，或只剩最后一个已提交样本）；`plx_poll` 重入或并发调用。`plx_subscribe` 未能在有限重试内取得稳定的已提交版本。SET 立即试写或查询时仍在途，或本机发送缓冲区已满。`PLX_ERR_AGAIN` 是 deprecated alias |
| `PLX_ERR_IO` | -12 | daemon 控制连接、映射或 `mmap` 等系统操作失败 |
| `PLX_ERR_TIMEOUT` | -13 | 等待上条 SET 或排空超时，已提交的消息不受影响 |
| `PLX_ERR_DELIVERY` | -14 | SET 等待的订阅退出或节点下线 |

除 `plx_poll` 的 `0` 表示超时外，其余接口返回负数均为失败。
`plx_open` 失败返回 `NULL`，`plx_close` 没有返回值。

本后端在通用含义之外还有以下专有语义：

- 对未映射的具体 topic 发布时，库自动查找或创建。
- `plx_pub` 路径不因订阅者慢而返回 busy；订阅者只取最新可读值。
- 同一 topic 用不同 `max_size` 重复初始化返回 `PLX_ERR_INVAL`。
- 协议 v12 起订阅不再申请共享槽位，单 topic 订阅数没有固定上限；超过单上下文 64 个订阅返回 `PLX_ERR_LIMIT`。

## 2. 初始化与背压

### 事件循环

一个上下文可以同时收消息、定时和发布。以下程序每 10 ms 发布一次状态，第三次提交一条 SET。收到自己的 SET 后停止，退出循环时确认回调已经完成。运行前启动本机 `plexusd`，示例使用本机私有名称。

```c
#include <plexus/plexus.h>
#include <stdio.h>

typedef struct example_s {
    plx_ctx_t *ctx;
    unsigned count;
    int status;
} example_t;

static void tick(plx_ctx_t *ctx, void *ud)
{
    example_t *app = ud;
    ++app->count;
    app->status = plx_pub(ctx, "demo/state", &app->count, sizeof(app->count));
    if (app->status == PLX_OK && app->count == 3) {
        app->status = plx_set(ctx, "demo/done", NULL, 0, 0);
    }
    if (app->status != PLX_OK) {
        plx_stop(ctx);
    }
}

static void receive(plx_msg_t *msg, void *ud)
{
    example_t *app = ud;
    printf("%s %zu bytes\n", msg->topic, msg->len);
    if (msg->kind == PLX_MSG_SET) {
        plx_stop(app->ctx);
    }
}

int main(void)
{
    example_t app = {plx_open(NULL), 0, PLX_OK};
    int ok = app.ctx && plx_sub(app.ctx, "demo/*", receive, &app) > 0 &&
             plx_timer(app.ctx, 10, tick, &app) > 0 &&
             plx_run(app.ctx) == PLX_OK && app.status == PLX_OK &&
             plx_set_wait(app.ctx, "demo/done", 500) == PLX_OK;
    plx_close(app.ctx);
    return ok ? 0 : 1;
}
```

- `plx_sub` 和 `plx_subscribe` 使用同一回调签名。需要在消息回调中发布时，可以把上下文或含上下文的业务对象作为 `ud`。定时器回调直接取得上下文。
- 周期 `plx_timer` 要求正毫秒数，单次 `plx_delay` 允许零延时。二者从登记时起算，返回正 ID 或负错误码。回调可以新增定时器，也可以用 `plx_timer_cancel(ctx, id)` 取消等待中的任务或当前周期的后续触发。已执行完或已取消的 ID 返回 `PLX_ERR_NOTFOUND`。
- `plx_run` 在调用线程串行执行回调，无订阅和定时器时直接返回 `PLX_OK`。纯定时任务不需要 daemon。时钟使用 `CLOCK_MONOTONIC`，周期按原节拍推进，错过多次只执行一次。每轮最多处理 32 个到期任务和 32 次消息回调。慢回调会推迟其他任务。
- 在本轮回调中用 `plx_stop(ctx)` 停止。当前消息的 SET 回执仍会完成，剩余订阅和定时器留给下次 `plx_run`。没有运行中的循环时停止返回 `PLX_ERR_INVAL`。仅允许上下文所属线程操作，不支持跨线程或信号处理程序调用。
- 回调可用 `plx_pub` 和 `plx_set(..., 0)`。上一条 SET 仍在途时，试写返回 `PLX_ERR_BUSY`，本条未提交。可通过定时器稍后重试。带正超时的 SET、`plx_set_wait`、修改订阅或重入调度均返回 `PLX_ERR_BUSY`。在循环返回后再关闭上下文。
- 已有主循环可以继续使用 `plx_poll`，它只调度消息，保留原回调限制。定时器只由 `plx_run` 驱动。

### 首次写入和容量选择

每次 PUB 和 SET 都传递本条的实际字节数 `len`。固定结构可传 `sizeof(value)`，指针所指的对象可传 `sizeof(*ptr)`，变长数据传编码器返回的有效长度。空消息允许 `NULL, 0`。库不扫描字符串，不读取指针指向的分配区大小。

直接发布到新名称时，由 daemon 在第一次自动初始化时固定字节数。之后所有发布者的 PUB 和 SET 都必须与首条等长。即便第一条是零字节，后续也只能写空消息。过长或过短均返回 `PLX_ERR_INVAL`，不修改原值，不等待前一条 SET。超过接口自身的硬上限时沿用原错误码。订阅、网络预映射和查询不会抢先固定业务长度。

```c
uint32_t flags = 0x05u;
plx_pub(ctx, "node/flags", &flags, sizeof(flags));
flags |= 1u << 7;
plx_set(ctx, "node/flags", &flags, sizeof(flags), 0);
```

同一代 topic 的规则跨进程保持。只重启一个发布者不会改变仍有引用的区域。最后一个引用释放、名称真正销毁后，新一代可重新选择长度。网络目录可能持有长期引用。网络传递原始字节，跨平台结构体需要自行统一字节序、对齐和字段布局。

变长字符串、可变长度编码和大对象可在首条消息前显式创建。`plx_topic_init_small(ctx, name, 64)` 允许 0 到 64 B，`plx_topic_init(ctx, name, 65536)` 允许 0 到 4096 B。显式重复初始化必须与已有区域规格一致，不能把已经定长的名称切换为变长。超过 4096 B 的 PUB 必须预先准备本机大对象。

本机和按需路由使用下表。预留空间与业务长度分开，自动初始化的 topic 即使有剩余空间也只能写入首条的字节数。表中按 4 KiB 页计算，不包含每个 topic 独立的 64 B 目录项、连接位图、名称池和进程开销。

| 首条实际长度 | 每个 topic 的数据区空间 | 每页可容纳数量 |
| --- | ---: | ---: |
| 0–8 B | 192 B，页末一项含余量共 256 B | 21 |
| 9–64 B | 1024 B | 4 |
| 65–256 B | 2048 B | 2 |
| 257–512 B | 4096 B | 1 |
| 513–1152 B | 8128 B | 每个占 2 页 |
| 1153–2048 B | 12288 B | 每个占 3 页 |
| 2049–4096 B | 65536 B 区域，预留 24576 B | 每个预留 6 页 |

传统位图路由继续使用 65536 B 区域，源端同样校验自动初始化的固定长度。跨机单条上限仍为 1092 B，有远端目标的超限 SET 返回 `PLX_ERR_LIMIT`。

首次映射会访问 daemon。网络源首次自动创建时，已传播到源端的订阅会触发绑定，发现阶段最多等一个租约。`timeout_ms` 只限制等待上一条 SET 的时间。尚未传播的订阅或未及时确认的目标不会补收历史命令。对时延敏感或批量创建大量名称时，建议提前显式初始化，在进入循环前用 `plx_topic_targets` 验证目标数。后续写入复用缓存，路由在初始化时确定。

订阅端可先登记精确名称或通配模式，后续创建的区域在调度时映射。回调外的 `plx_snapshot` 和 `plx_topic_stats` 在查找未命中时也会刷新新增匹配项，不推进消费游标。查询和 `plx_set_wait` 均不会创建 topic。

`plx_pub` 不再按最慢订阅者游标做背压：无论有没有订阅者，`plx_pub` 都写入
ring。订阅者下一次 `plx_poll` 只取当前最新可读值，允许跳过中间消息。
若三个非 active 槽均被占用，或 CAS 抢槽重试耗尽，发布返回 `PLX_ERR_BUSY`。订阅不占用共享槽位。

## 3. 生命周期

```text
plx_open
  -> 按需登记 plx_sub / plx_timer / plx_delay
  -> 直接 plx_pub / plx_set，或在回调中发布
  -> plx_run，回调中 plx_stop
  -> plx_unsubscribe
  -> plx_close
```

shared memory 进程还需先运行 `plexusd`。
`plx_open` 本身不连接 daemon，首次写入、显式初始化或订阅时发起控制请求。

## 4. plx_topic_init

```c
int plx_topic_init(plx_ctx_t *plx, const char *topic, size_t max_size);
```

| `max_size` | 行为 |
| --- | --- |
| 17088 至 1048575 | 按页分配固定 4 槽，单次发布上限 4096 B。v29 数据区头 128 B，每槽 4160 B，沿用 v14 的申请下限。另有独立 SET 槽，4 KiB 页上最小区域为 24576 B |
| 1048576 至 2147483648 | 本机大对象模式，ring 按最小区域分配，独立 memfd 提供四段各 `max_size` 字节的稀疏映射。超过 4096 B 的样本放入对应段，在回调期间固定该段。受进程地址空间和可用内存限制 |
| 传统位图网络路由 | 两端一律申请 65536 B。镜像拒绝业务调用 `plx_pub`，仅网络线程导入。网络只同步不超过 1092 B 的完整样本 |

规则：

- 第一次申请决定区域，之后不动态扩容。
- 同一上下文重复初始化同一 topic，大小必须一致。
- 不同进程重复初始化由 daemon 幂等返回原区域，原始大小不同返回 `PLX_ERR_INVAL`。
- 区域小于最小值返回 `PLX_ERR_INVAL`，超过 2 GiB 或超出连接配额返回 `PLX_ERR_LIMIT`。
- 全局 arena 或 topic 记录耗尽返回 `PLX_ERR_NOMEM`。
- daemon 不存在、协议失败或映射失败返回 `PLX_ERR_IO` / `PLX_ERR_PROTO`。

需要预分配的发布端可按完整名称调用此接口。精确和通配订阅均可直接登记，回调返回实际名称。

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
- 普通模式要求 `len <= PLX_MAX_PAYLOAD`，大对象模式要求 `len <= max_size`。
- `data == NULL` 仅在 `len == 0` 时合法；0 字节 payload 仍会发布一条空消息。

shared memory 路径：

1. 查找当前上下文的映射，首次写入按需向 daemon 申请。
2. 读取 `ctrl`，CAS 抢占一个非 active 且 `owner == 0` 的空闲槽（协议 v29 固定 4 槽）。
3. 设置新的奇数 `seq`（崩溃遗留的奇数槽不经过偶数），从 `pub_seq` 分配版本，再写入 payload（默认 `memcpy`；定义 `PLX_STRICT_ATOMIC_COPY` 时按 64 位原子字）和 `payload_len`。
4. 写入 `seq = version << 1` 提交槽位，仅当新版本更高时 CAS 更新版本与槽号，再单独释放 `owner` 并更新发布计数。
5. 以 `seq_cst` 递增 `doorbell`，随后检查等待位图，非空时发布者直接调用 `FUTEX_WAKE(INT_MAX)`。

没有订阅者也返回 `PLX_OK` 并写入 ring；三个非 active 槽均被占用或 CAS 重试耗尽时返回 `PLX_ERR_BUSY`。订阅者只取最新值，不保证逐条收到。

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
     * notifications: wakes 的兼容字段，始终与 wakes 相同
     * wakes: 发布者调用 FUTEX_WAKE 的次数，不计断连兜底唤醒
     * waiters: 当前登记等待的连接数量 */
}
```

`wakes` 不是内核实际唤醒的线程数。`publishes` 与 `wakes` 分别读取，不构成同一时刻的原子快照，两者之差不表示合并次数。

### 读取最新值 plx_snapshot

```c
uint8_t buf[PLX_MAX_PAYLOAD];
plx_snapshot_t info;
int rc = plx_snapshot(ctx, "imu.pose", buf, sizeof(buf), &info);
```

成功时 `info.len` 给出字节数，`version` 是本机提交版本，`source_version` 是源端版本，`remote` 标记镜像。`age_ns` 以 ns 表示本机发布后的时间，镜像为源端发送前的年龄加本机接收后的驻留时间，未计在途延迟。源端重启时源版本可以回到 1。数据与元信息经同一次稳定读取获得，`plx_poll` 的游标不变。

`PLX_ERR_NOTFOUND` 表示没有初始化或尚无值。容量不足或当前样本大于 4096 B 返回 `PLX_ERR_LIMIT`。争用返回 `PLX_ERR_BUSY`。失败时不要读取输出缓冲。网络需求来自 `plx_subscribe`，仅调用快照不会传播需求，见[双机指南](two-node.md)。

## 5.2 plx_set 与 plx_set_wait

`plx_set(ctx, topic, data, len, timeout_ms)` 成功表示本条已写入本机 SET 共享槽。有目标时还会提交控制记录。仅在上一条尚未完成时等待写入资格。空订阅立即完成并返回 `PLX_OK`。首次写入可自动建区。纯本机上限 4096 B，存在跨机订阅时上限 1092 B。

`plx_set_wait(ctx, topic, timeout_ms)` 等待本机所有订阅回调返回和在线目标 daemon 接管。它读取该源 topic 最近一次排空的结果。两个函数均接受 0 毫秒立即尝试，忙时返回 `PLX_ERR_BUSY`。正值代表等待上限，超时返回 `PLX_ERR_TIMEOUT`，不会撤回已提交的消息。

详见[确认条件、回执时序及故障处理](set.md)。SET 使用原有订阅和回调，独立于 PUB 最新值和快照。

## 6. plx_sub 和 plx_subscribe

```c
plx_sub_id_t plx_subscribe(plx_ctx_t *plx, const char *pattern,
                           plx_cb_t cb, void *ud);
```

`pattern` 中没有星号时精确匹配，保留原有用法。含星号时直接登记通配订阅。每次调用产生独立 ID。

参数约束：

- `plx` 非空。
- `cb` 非空。
- `pattern` 非空且长度 1..64 字节。
- `ud` 会原样传给回调，可为 `NULL`。
- 同一上下文订阅数量超过内部上限返回 `PLX_ERR_LIMIT`。

返回值：成功返回正数订阅 ID，上下文内唯一；
失败返回 `PLX_ERR_INVAL`、
`PLX_ERR_LIMIT`、`PLX_ERR_NOMEM`、`PLX_ERR_PROTO`、`PLX_ERR_IO` 或 `PLX_ERR_BUSY`。

订阅以当时已成为 active 的样本版本为起点，不读取历史消息；尚未成为 active 的写入不计入起点。
若有限重试内无法取得稳定的已提交版本，返回 `PLX_ERR_BUSY`，调用方可重试。
读游标保存在进程本地，daemon 另行登记 SET 订阅槽。跨机登记按源端已提交的版本排除旧值。导出 topic 初次发现和镜像端订阅登记各自最多等待一个租约，离线时仍可在本机初始化。详见[上线与重启](two-node.md#上线与重启)。

### 通配订阅

`*` 匹配零个或多个字符，可以跨越 `/`。匹配区分大小写，覆盖整个名称。可以使用多个星号。`?` 和方括号没有特殊含义。星号可用于订阅表达式与导出规则，不能用在具体 topic、发布、快照或静态路由名中。

| 模式 | 匹配示例 | 排除示例 |
| --- | --- | --- |
| `node-info` | `node-info` | `node-info/1`、`node-info2` |
| `node-info*` | `node-info`、`node-info/1`、`node-info/2/rate`、`node-info2` | `my-node-info` |
| `node-info/*` | `node-info/1`、`node-info/2/rate` | `node-info`、`node-info2` |
| `node-*/rate` | `node-info/2/rate` | `node-info/2/rate2` |
| `*` | 本机目录中的所有具体名称，含已配置的网络镜像 | 未配置跨机路由的其他节点私有 topic |

```c
#include <plexus/plexus.h>
#include <stdio.h>

static void on_info(plx_msg_t *msg, void *ud)
{
    (void)ud;
    printf("%s %zu bytes\n", msg->topic, msg->len);
}

int main(void)
{
    plx_ctx_t *ctx = plx_open(NULL);
    if (!ctx) {
        return 1;
    }
    plx_sub_id_t id = plx_subscribe(ctx, "node-info*", on_info, NULL);
    int rc = id > 0 ? plx_poll(ctx, 5000) : id;
    if (id > 0) {
        (void)plx_unsubscribe(ctx, id);
    }
    plx_close(ctx);
    return rc == 1 ? 0 : 1;
}
```

上例最多等待五秒，处理一批后退出。持续运行的应用可以直接调用 `plx_run`。零匹配时也能订阅成功。daemon 自动登记后续创建的匹配项，库在下次轮询时按实际容量映射它们，回调中的 `msg->topic` 始终为具体名称。旧 PUB 只通过 `plx_snapshot` 读取，旧 SET 不重放。

- 每个模式只占一个订阅 ID。一个上下文最多 64 个 ID，自动映射和手动初始化共同使用同一连接的动态引用表及字节配额，可通过 daemon 的 `--client-topics` 设限。初次登记超限返回 `PLX_ERR_LIMIT` 并撤销本次新增引用。后续新 topic 超限时，`plx_poll` 报告错误，已有匹配项仍可继续轮询。
- 分别订阅 `node-info*` 和 `node-info/1` 后，`node-info/1` 的消息会分别触发两个回调。退订其中一个 ID 不影响另一个。退订整个模式同时停止发现，释放没有其他订阅使用的自动映射。
- 每个具体 topic 的 PUB 游标和 SET 写入资格互相独立。跨节点沿用相同 API，配置见[双机指南](two-node.md#跨节点通配订阅)。

### 精确订阅示例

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
    int unsubscribe_status = PLX_OK;
    int exit_status = 0;
    bool subscribed = false;

    ctx = plx_open(NULL);
    if (ctx == NULL) {
        (void)fprintf(stderr, "plx_open failed\n"); /* 输出失败不影响流程。 */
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
- 返回 0 表示超时或本次检查无事件。`timeout_ms=0` 跳过事件等待，新映射发现、SET 读取及回执仍可能执行同步控制请求。
- 返回负数：参数、协议或系统错误。
- `timeout_ms > 0`：有限等待。
- `timeout_ms == 0`：立即检查。
- `timeout_ms == -1`：持续等待；其他负数返回 `PLX_ERR_INVAL`。

每次扫描先检查当前订阅的 SET，回调返回后发送确认。没有待投递 SET 时，PUB 接收路径从 `ctrl.active_idx` 取得槽，从偶数 `seq` 取出 `version = seq >> 1`。若 `version > cursor`，复制有效 payload（默认 `memcpy`；定义 `PLX_STRICT_ATOMIC_COPY` 时按 64 位原子字）；acquire fence 后复查槽序号和完整 `ctrl`，两者均未变化才可交付。小样本回调拿到本地副本，大对象回调拿到临时固定的共享段。二者只在回调内有效，topic 来自当前订阅上下文。
空 ring 时订阅者先在每个去重 topic 的等待位图上以 `seq_cst` 置本连接的 bit，记录 `doorbell` 并复查全部订阅；快照竞争时重扫，否则等待 topic 级 `doorbell`；多 topic 使用 `futex_waitv`。通配订阅额外占用一个目录通知位。等待项超出内核向量上限时，前 128 项保持直接唤醒，其余项最多每 10 ms 重扫一次。发布者在等待位图非空时直接执行 `FUTEX_WAKE(INT_MAX)`；daemon 在 SET 入队和断连回收时也会唤醒等待者。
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

退订先由 daemon 撤销订阅槽，再从本地订阅列表移除并释放指定节点（包括读游标）。最后一个绑定退出即回收自动映射和该连接的配额。显式调用过 `plx_topic_init` 的映射保留至 `plx_close`。
客户端不回收 topic 区域，也不 `shm_unlink` 全局 arena。

- `id` 必须是 `plx_subscribe` 返回的任一有效订阅 ID。
- 成功返回 `PLX_OK`。
- `plx` 为空或 ID 无效返回 `PLX_ERR_NOTFOUND`。

`plx_close` 会释放全部本地订阅节点，然后释放所有 topic 映射、控制连接和 arena fd。
由于 `close` 没有返回值，持续系统调用失败时无法向调用者报告残留状态；
daemon 统一拥有全局区域，正常退出时解除 arena 名称。

## 9. 最小可运行示例

下面两个文件分别是最小发布端和订阅端。
发布端先 `plx_topic_init` 再发布 5 字节 `hello`，
订阅端直接订阅、轮询并打印收到的 topic、长度和 payload。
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

- **上线顺序**　任一方可以先启动。订阅从登记时已提交的位置开始，历史状态可用 `plx_snapshot` 读取最新小样本。离线 SET 不补发。
- **初始化**　同名发布者使用一致的 `max_size`。精确名称与带星号的模式均可直接传给 `plx_subscribe`。
- **按容量选择模式**　普通模式最小 17088 B，达到 1 MiB 时切换到大对象模式。
- **检查每个返回值**：不要把 `plx_pub` 的 `PLX_OK` 理解成对端已收到；
  它只表示本机发送或写入路径没有报错，当前没有 ACK。
- **PLX_ERR_BUSY**：发布无法抢槽或订阅无法读取稳定的已提交版本时，调用方可稍后重试；`plx_poll` 重入或并发调用也会返回该错误。旧名 `PLX_ERR_AGAIN` 保留为 deprecated alias。
- **控制面失败**：控制 socket 的 I/O 或协议错误会使上下文失效，
  此后 `plx_topic_init` / `plx_pub` / `plx_set` / `plx_set_wait` / `plx_subscribe` / `plx_poll` / `plx_topic_stats`
  一律返回 `PLX_ERR_PROTO`，必须 `plx_close` 后重新 `plx_open`；旧映射不得继续使用。
- **最新值语义**：`plx_pub` 允许跳过中间值。需要确认投递时使用 `plx_set`。
- **不要持有消息指针**：`plx_msg_t` 的 `topic`、`data` 只在本次回调内有效；
  需要保留时请自行复制。
- **持续接收要循环 poll**：一次 `plx_poll` 最多处理 `PLX_POLL_BATCH`（当前 32）个事件，
  队列中还有数据时下一次调用立即返回。
- **一个上下文可以有多个订阅**：每次 `plx_subscribe` 返回唯一 ID，
  `plx_unsubscribe` 按 ID 移除；同一进程可创建多个独立上下文，每个上下文由一个线程操作。
- **匹配大小写**　`demo.basic` 与 `demo.Basic` 是两个 topic。`*` 是唯一的通配符。
- **回调里不要执行重入或生命周期操作**：回调在 `plx_poll` 调用线程中同步执行；
  回调内调用 `plx_poll()` 会被原子 guard 拒绝并返回 `PLX_ERR_BUSY`；
  也不要在其他线程并发调用 `plx_poll()`，应改为单线程轮询或在回调中设置标志。
  详见 [known-limitations.md](known-limitations.md)。
- **正常清理**：显式 `plx_unsubscribe` 或直接 `plx_close` 都可以。
  客户端不回收 topic 区域；等待位、订阅兴趣位和大对象固定标记由 daemon 在断连时清除，
  崩溃写者占用的槽同样在断连时回收，详见 [known-limitations.md](known-limitations.md)。
- **单线程使用**：当前实现没有内部锁，建议一个上下文只在一个线程中使用。

## 11. demo

`procTX` 对两个 topic 执行：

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
这个示例使用 `plx_pub`，业务数据在 daemon 分配的共享区域中传递。

更完整的实现边界见 [development-guide.md](development-guide.md)、
[known-limitations.md](known-limitations.md) 与 [README.md](../README.md)。

小载荷可用 `plx_topic_init_small(ctx, name, payload_limit)`，限值与开销见[分档布局](scale.md)。

发布端可用 `plx_topic_targets(ctx, name)` 查询该具体源已确认的远端节点数，不含本机，失败返回负数。详见[批量同步](scale.md)。
