# plx_set 写前等待与确认投递

从 v0.7.2 起，`plx_set` 提交本条后立即返回。只有同一个 topic 的上一条 SET 还没有完成时，下一次写入才需要等待。`plx_pub` 继续同步最新值。两者复用 `plx_subscribe` 和 `plx_poll`，建议用不同的 topic 区分状态和命令。

```c
int plx_set(plx_ctx_t *plx, const char *topic, const void *data, size_t len,
            int timeout_ms);
int plx_set_wait(plx_ctx_t *plx, const char *topic, int timeout_ms);
```

## 一次写入的时序

| 时刻 | 发布者 | 订阅者与 daemon |
| --- | --- | --- |
| 1 | `plx_set(A)` 成功写入本机控制套接字，立即返回 | A 进入待确认状态 |
| 2 | 发布者可以继续计算 | 本机执行 A 的回调，源 daemon 将 A 送到在线目标 |
| 3 | 若 A 未完成，`plx_set(B)` 等待，B 仍在调用方 | A 的各路确认陆续到达 |
| 4 | A 完成，发布者写入 B 并立即返回 | 开始处理 B |
| 5 | 末条需要确认时可调用 `plx_set_wait` | B 完成后唤醒等待者 |

有目标时，A 完成要求**本机每个订阅的回调都已返回**，并且**所有选中的远端 daemon 都已接管**。同一进程订阅两次需要两次确认。远端保存消息和自己的订阅清单后即回执，自行跟踪远端回调。回调为 `void`，业务操作的结果需要应用另行反馈。

`plx_set` 返回 `PLX_OK` 时数据已复制，调用方可以复用缓冲区。它不等待本机 daemon 响应、回调或网络。`plx_set_wait` 不写入消息，等待该源 topic 空闲并返回最近的投递结果。从未写入时返回 `PLX_OK`。多发布者共享这个状态，后续写入会替换旧结果。需要把结果与某条命令对应时请使用单一发布者，并在下一次写入前检查。

## 等待参数

| `timeout_ms` | `plx_set` | `plx_set_wait` |
| --- | --- | --- |
| `0` | 立即试写，上一条仍在途则返回 `PLX_ERR_BUSY` | 立即查询，仍在途则返回 `PLX_ERR_BUSY` |
| 正数 | 最多等待这些毫秒获取写入资格 | 最多等待这些毫秒排空 |
| 负数 | `PLX_ERR_INVAL` | `PLX_ERR_INVAL` |

超时返回 `PLX_ERR_TIMEOUT`。例如等待 A 时 `plx_set(B)` 超时，B 没有提交，A 仍会继续投递。`plx_set_wait` 超时也不会撤销 A。等待预算按单调时钟计算，多个发布者竞争同一个 topic 时共享写入位置，各自的预算不会因唤醒而重置。

## 建立订阅链

1. 两端使用 v0.9.1，分配源和目标进程各自的上下文。源端先 `plx_topic_init`。精确和通配订阅端均可直接调用 `plx_subscribe`。跨机在两端配置同一行 `topic 4 1 sensor.mode`，表示节点 1 是唯一源，使用 65536 B 区域。SET 可独立于 `sync` 使用。
2. 订阅进程调用 `plx_subscribe(ctx, "sensor.mode", on_mode, NULL)`，随后循环 `plx_poll(ctx, -1)`。`plx_topic_init` 只登记区域，真正的订阅从注册回调开始。
3. 两个进程可以任意顺序启动。在线时，镜像端登记等待源端确认。对端离线时本机仍可以独立初始化。建链、准入或登记尚未完成的节点不会补收之前的 SET。详见[上线与重启](two-node.md#上线与重启)。

```c
/* 源端已打开 ctx。调用方负责检查 rc，并在使用结束时关闭上下文。 */
uint8_t mode = 2u;
int rc = plx_topic_init(ctx, "sensor.mode", 65536u);

if (rc == PLX_OK) {
    rc = plx_set(ctx, "sensor.mode", &mode, sizeof(mode), 0);
}
if (rc == PLX_OK) {
    /* 期间可以执行其他业务。末条需要确认时再等待。 */
    rc = plx_set_wait(ctx, "sensor.mode", 1000);
}
```

源端提交时固定本机订阅和已准入、已上报该订阅的在线节点。发往每个节点的消息都带有目标登记版本，重试保持原版本。目标 daemon 只为该版本时已登记且仍在线的订阅入队。两个订阅进程同时收听同一 topic 时，即使其中一个进程重启，另一个仍然能收到旧命令。新进程不会补收。单独丢失周期 FILTER 不会使已登记的 SET 目标消失。明确退订会更新后续目标。链路或授权失效时移除该节点的发布和订阅资格。重连须重新准入和登记。旧 PUB 镜像仍可读取，断链期间没有 SET 补发。

## 通配订阅的确认

`plx_subscribe(ctx, "node-info*", cb, NULL)` 可以先于具体 topic 创建。`node-info/1` 和 `node-info/2` 分别维护自己的待确认集合，前者未消费时仍可向后者写入。重叠模式与精确订阅分别确认。退订时用登记返回的 ID 一次移除所有匹配项。跨机仍按具体 topic 选出目标 daemon，同一目标只接管一份，再按本机实际登记数投递。

## 容量与异常

- `len` 为零时可用 `NULL`。纯本机上限 4096 B，存在跨机订阅时上限 1092 B。超限返回 `PLX_ERR_LIMIT`。
- 只有源节点可以写网络 topic。未初始化时返回 `PLX_ERR_NOTFOUND`。已初始化且没有在线订阅时，`plx_set` 仍然写入独立共享槽，立即完成并返回 `PLX_OK`。`plx_set_wait` 此时也返回成功。该数据不会进入订阅队列或 PUB 快照。
- 本机套接字缓冲区满时，写入返回 `PLX_ERR_BUSY`，本条没有提交。控制连接损坏时，本次返回 `PLX_ERR_IO`，后续操作返回 `PLX_ERR_PROTO`，应关闭并重新创建上下文。一个上下文可以先提交再轮询自己的订阅。在消费自己的上一条前不要用该上下文阻塞等待。回调内调用这两个接口均返回 `PLX_ERR_BUSY`。
- 上一条的订阅者在确认前退出或目标在接管前离线时，daemon 会继续跟踪剩余的确认。排空后 `plx_set_wait` 可读到 `PLX_ERR_DELIVERY`。目标回复已无订阅时统一返回 `PLX_ERR_DELIVERY`，与本机未初始化区分。目标分配失败仍可返回 `PLX_ERR_NOMEM`。已接管的目标继续处理。后续写入按新的在线集合提交。
- 每个目标 topic 最多保留 16 条尚未完成的消息。目标队列满时源 daemon 以相同 ID 重试。第 17 条可以留在源端，直到目标接管才释放源端位置。第 18 条会遇到背压。各订阅按接管顺序独立消费。目标持续回复队满时，未确认的消息会保留。长期不轮询的订阅可能一直阻止后续写入。
- 队列保存在内存中，目标 daemon 重启会丢失未投递消息。没有持久化或跨重启的恰好一次承诺。源端收到的接管回执不会因后续目标进程退出而撤回。

## 实现与复验

发布者通过共享通知表的 `set_state` 原子地取得写入资格，读取成员版本，再把数据写到 PUB 四槽之后的独立 SET 槽，最后原子提交长度。有接收方时用 `MSG_DONTWAIT` 向 Unix `SOCK_SEQPACKET` 写入 40 B 控制记录。daemon 从共享槽复制数据进行投递。未取得写入资格的超时请求不会接触该槽。竞争者用同一状态字上的 futex 等待。daemon 读完已提交的 SET 后才回收关闭的发布连接。`plx_poll` 优先读取该订阅的 SET，回调返回后以投递 ID 确认。SET 不推进 PUB 游标，不修改 `plx_snapshot` 或 PUB 计数，两条路径之间不保证全局顺序。

目标 daemon 在日志中输出累计接管数 `accepted`、已全部回调数 `delivered`、尚在等待数 `pending` 和存在订阅退出的未完整送达数 `abandoned`。按消息计数，同一条消息只计一次。协议和重传见[双机指南](two-node.md)。

```sh
make -j4 debug
python3 tests/cluster.py --set
# 可选 DPDK 虚拟端口
make -j4 dpdk
PLX_BUILD=build-dpdk python3 tests/cluster.py --memif --set
```

## 回执持续丢失

源 daemon 从第一次发送起，按目标和消息号分别计时。一个租约内没有匹配该消息号和订阅版本的有效回执，会在下一次约 20 ms 的重试检查时停止向该目标发送。心跳、其他消息的确认以及调用方的等待超时均不重置计时。目标明确回复队满会续期，正常的本机慢回调和远端队满仍会限制下一次写入。

失去确认的目标被移出本条消息的等待集合，继续跟踪本机和其他目标。全部结束后 plx_set_wait 可返回 PLX_ERR_DELIVERY。回执丢失时目标可能已经接管甚至执行，调用方不应假定命令没有执行。下一次写入仍按当前登记的目标集合提交。过期时发送一次 RETIRE，尽力拒收仍在途的旧副本。它本身也可能丢失，无法撤回已接管的消息。日志 unconfirmed 累计因持续无回执而结束的远端目标次数。
