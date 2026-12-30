# Plexus v0.6.0

Linux 最新值发布订阅实验。应用直接读写本机共享内存。`plexusd` 管理 arena、连接回收、通知表和大对象。v15 内部协议要求一同升级并重启 daemon 与客户端。全部源码为 UTF-8 无 BOM。

| 版本 | 能力 | 新增验证 |
| --- | --- | --- |
| v0.4.0 | 分离 meta 与 data，独立大对象、配额和稳定快照 | 28 项本机检查、回调期间固定大对象、配额、1537 个 topic 扩容与旧映射读写 |
| v0.5.0 | 静态 UDP 链路、52 B 帧头、版本协商与双向探活 | 两个独立 daemon 的 UDP 握手、断链、重连，以及错误版本和错误会话应答拒绝 |
| v0.6.0 | 域掩码准入、唯一应答者、超时撤权与完整成员视图 | 三个节点的域交集拒绝与加入、成员集合收敛、应答者暂停时撤权及恢复 |

[UDP 实验指南](doc/two-node.md)说明如何按静态配置启动两个节点。本阶段只传输控制报文。

## 构建和验证

```sh
make -j4 debug
make check
make -C perf
```

单机运行 `build/bin/plexusd`。可选 `--arena-bytes N` 限制数据 arena，`--client-bytes N` 限制连接登记容量，`SIGUSR1` 输出逐 topic 统计。设置相同的 `PLX_INSTANCE` 可以选择独立的本机实例。普通 topic 的 `max_size` 下限为 17088 B，单次载荷上限 4096 B。1 MiB 起使用独立大对象，最大 2 GiB。

[API 使用说明](doc/api-usage.md) · [共享内存设计](doc/shared-memory-design.md) · [CI 清单](doc/ci-checklist.md) · [验证记录](doc/verification.md) · [后续规划](doc/feature-list.md)
