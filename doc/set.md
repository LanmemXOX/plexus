# plx_set 确认投递

`plx_pub` 用于同步最新状态。`plx_set` 适合需要逐条交付的短消息，例如切换传感器工作模式。两者使用相同的 `plx_subscribe` 和 `plx_poll`，建议用不同的 topic 区分状态和命令。

```c
int plx_set(plx_ctx_t *plx, const char *topic, const void *data, size_t len,
            int timeout_ms);
```

## 成功条件

| 接收位置 | 源端等待的事件 |
| --- | --- |
| 本机 | 本次投递包含的每个订阅都已执行回调并正常返回。同一进程订阅两次需要两次确认 |
| 远端 | 每个目标 daemon 已保存完整消息和自己的订阅清单，发回成功回执。它独立跟踪后续回调 |

两个条件都满足才返回 `PLX_OK`。回调为 `void`，返回只表示客户端已经收到。业务操作是否执行成功需要应用另行反馈。即使远端应用暂时没有调用 `plx_poll`，源端也可以成功返回。

## 建立订阅链

1. 两端使用 v0.7.1，分配源和目标进程各自的上下文。源和订阅端都要先 `plx_topic_init`。跨机在两端配置同一行 `topic 4 1 sensor.mode`，表示节点 1 是唯一源，使用 65536 B 区域。SET 可独立于 `sync` 使用。
2. 订阅进程调用 `plx_subscribe(ctx, "sensor.mode", on_mode, NULL)`，随后循环 `plx_poll(ctx, -1)`。`plx_topic_init` 只登记区域，真正的订阅从注册回调开始。
3. 首次跨机发送前等订阅传播完成。源端日志中目标的 `allowed=1`，`filter` 包含第 4 位（掩码 `0x8`）。仅看到 `members` 收敛时，订阅可能还在路上。静态拓扑稳定后即可持续发送。

```c
/* 源端已打开 ctx。调用方负责检查 rc，并在使用结束时关闭上下文。 */
uint8_t mode = 2u;
int rc = plx_topic_init(ctx, "sensor.mode", 65536u);

if (rc == PLX_OK) {
    rc = plx_set(ctx, "sensor.mode", &mode, sizeof(mode), 1000);
}
```

源 daemon 接受请求时固定本机订阅和已准入、已上报该订阅的在线节点。插入目标队列时固定目标端的本机订阅。后来加入的订阅不会补收旧命令。单独丢失周期 FILTER 不会使已登记的 SET 目标消失。明确退订会更新后续目标。链路或授权失效时移除该节点的发布和订阅资格。重连须重新准入和登记。旧 PUB 镜像仍可读取，断链期间没有 SET 补发。

## 容量与异常

- `timeout_ms` 是整个调用的正毫秒预算，按本机单调时钟计时。`len` 为零时可用 `NULL`。纯本机上限 4096 B，存在跨机订阅时上限 1092 B。超限返回 `PLX_ERR_LIMIT`，整条拒绝。
- 只有源节点可以写网络 topic。没有任何目标、未初始化或目标已无订阅时返回 `PLX_ERR_NOTFOUND`。目标选择以源端已知的在线订阅为准，尚未传播过来的订阅不计入成功条件。
- 每个源 topic 同时只接受一个 SET。相同上下文既订阅该 topic 又阻塞发送、在回调内调用、同 topic 已有在途请求或目标队列已满时返回 `PLX_ERR_BUSY`。回调内不要退订或关闭上下文。
- 本机订阅在确认前退出，或目标设备在回执前下线，会使该次投递失败（`PLX_ERR_DELIVERY`）。等到截止时间仍未完成返回 `PLX_ERR_TIMEOUT`。失败可能伴随部分投递，已经接管的远端消息继续处理。再次调用会产生新消息，非幂等业务可在载荷中携带业务 ID。
- 每个目标 topic 最多保留 16 条尚未完成的消息。各订阅按接管顺序消费，慢订阅不会阻塞其他订阅读取已入队消息。只要仍在线，目标 daemon 会保留未完成的记录。订阅退出后清除其待确认位并将该条标为未完整送达，其他订阅继续消费。
- 队列保存在内存中，目标 daemon 重启会丢失未投递消息。没有持久化或跨重启的恰好一次承诺。源端收到的接管回执不会因后续目标进程退出而撤回。

## 实现与复验

SET 使用 Unix `SOCK_SEQPACKET` 传递不可覆盖的消息副本和独立回执描述符。共享通知表只增加待处理位图，复用门铃唤醒。`plx_poll` 优先读取该订阅的 SET，回调返回后以投递 ID 确认。旧回执不能清掉新消息。SET 不推进 PUB 游标，不修改 `plx_snapshot` 或 PUB 计数，两条路径之间不保证全局顺序。

目标 daemon 在日志中输出累计接管数 `accepted`、已全部回调数 `delivered`、尚在等待数 `pending` 和存在订阅退出的未完整送达数 `abandoned`。按消息计数，同一条消息只计一次。协议和重传见[双机指南](two-node.md)。

```sh
make -j4 debug
python3 tests/cluster.py --set
# 可选 DPDK 虚拟端口
make -j4 dpdk
PLX_BUILD=build-dpdk python3 tests/cluster.py --memif --set
```
