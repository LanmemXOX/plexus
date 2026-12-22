# 当前版本已知限制

本文对应 Plexus v0.2.0 的 daemon 全局 arena + 固定 topic 区域，并包含 v0.3.0 no-slot 架构（协议 v12）的现状。所列内容是明确的阶段边界；v0.3.0 的实机并发验收见 [验证记录](verification.md)。

## 1. daemon 与区域生命周期

1. daemon 只负责分配和初始化，不恢复崩溃前的 topic 元数据；重启会清理旧名称并创建新 arena。
2. daemon 正常退出会 `shm_unlink` 全局 arena。已有映射可能暂时可访问，但不构成受支持的离线运行语义。
3. topic 引用归零时逻辑销毁记录并把区域加入空闲链表；当前不主动缩容、不整理碎片，长期碎片化仍可能占用 arena 空间。
4. 全局 arena 上限 1 GiB；topic 数不再固定限制，只受 arena 和系统内存约束。
5. 协议 v12 起共享内存不再保存订阅槽与读游标，客户端异常退出不会遗留共享订阅状态；
   等待位图由 daemon 在连接断开时清位，因此也没有等待者残留；崩溃写者遗留的写入中 claim
   由 daemon 断连回收；暂无租约或死亡检测。
6. 控制面 I/O 或协议失败会让上下文失效，必须重新 `plx_open`；旧映射不得继续使用旧连接 ID。
7. 同一上下文的重入或并发 `plx_poll` 返回 `PLX_ERR_BUSY`；读游标不做并发保护。

## 2. topic_init 与容量

1. `max_size` 是整个 topic ring 区域总字节数，不是 payload 大小；调用方必须预留 ring header（协议 v12 起固定 256 字节，不再含订阅槽）。
2. 同一 topic 的重复初始化必须使用相同原始 `max_size`，不同大小返回 `PLX_ERR_INVAL`。
3. 页对齐可能造成额外分配，但未利用的对齐余量仍属于该固定 topic。
4. 未 init 的发布/订阅返回 `PLX_ERR_NOTFOUND`。
5. 慢订阅者不会阻塞发布；订阅者只取最新可读值，中间消息可能被覆盖。没有订阅者时仍写入 ring。

## 3. 并发与事件

1. v0.2.0 发布路径不加锁；协议 v12 起订阅注册/退订同样不加锁（无共享槽位可分配），订阅数不再受固定槽位限制。
2. 订阅者依赖 daemon 扫描 dirty 后唤醒；adaptive 默认窗口会带来毫秒级链式延迟，`spin` 模式以 daemon 常驻 CPU 换取更低延迟。发布本身不调用 futex，也不会因唤醒失败回滚消息。
3. 单 topic 订阅数没有固定上限；约束来自单进程单上下文 64 个订阅、daemon 256 条控制连接和系统资源。
4. 回调内禁止 close 和 unsubscribe；回调内重入或跨线程并发 `plx_poll` 返回 `PLX_ERR_BUSY`。
5. 显式退订失败会保留公共和后端清理状态，可使用相同 ID 重试；`plx_close` 没有返回值，只能尽力释放本地绑定与映射。
6. 同一上下文的 poll 不得与其他线程的 unsubscribe/close 并发。
7. 多发布者共享同一个 `reserve_pos` 预留位置，读者只看 `committed_pos`；最新值模型不做容量背压，最后一个已提交样本不会被覆盖，没有可覆盖的槽位时 `plx_pub` 有界返回 `PLX_ERR_BUSY`。异常进程、daemon 重启和外部篡改共享元数据不属于本版可恢复场景。
8. 条件唤醒、cache line 隔离和 payload-only slot 这三项优化没有单独做过消融对比；v3 起
   整体虽有拓扑压测数据（见 `doc/perf-topology-report.md`），但无法把整体收益归因到
   其中某一项，也不能用设计讨论中的理论数值代替压测。

## 4. 控制面与资源安全

1. 控制 socket 仅做本机同 UID 的固定消息协议，不包含跨节点认证或 TLS。
2. `PLXD_CONTROL_TIMEOUT_SEC` 只限制客户端控制 socket 的发送/接收等待，不覆盖所有可能阻塞的 mmap/flock 操作。
3. daemon 顺序处理控制连接，慢客户端会影响其他 init 请求；业务 pub/poll 不经过该控制循环。
4. 客户端按 API 只映射 daemon 返回区域，但本版本不把共享内存边界解释为对恶意进程的内存安全沙箱。
5. `mmap`、`shm_open`、控制 socket 和 futex 的故障注入仍需 Linux 实机覆盖；数据面已不再使用 `flock`。

## 5. 验证边界

- GitHub Action 只在 commit message 第二行起出现独立行 `action: debug`（或手动触发）时运行，
  当前验证编译、产物、`script/run_demo.sh` 与 perf 工具构建，不等于并发、协议交互或异常路径验收。
- 本工作区已在 16 vCPU Linux 容器（Linux 6.8、GCC 15.2）完成构建、demo、257/769/1025/1537
  topic 扩容测试、v3 运行时回归与 perf 冒烟；初始验证日期 2026-11-26，v0.1.0 发布复测日期
  2026-12-01，命令与实际输出见 [验证记录](verification.md)。该记录不写死提交哈希，
  避免文档与分支 HEAD 对不上。原独立扩容测试已在 v0.1.0 发布后移除，后续 CI 验收点见
  [CI 验收清单](ci-checklist.md)。
- 已覆盖（v0.1.0 发布时的手工验证与脚本）：编译与 `run_demo.sh`、动态 topic 边界上的重复 init/不同 `max_size`/基本 `plx_pub`/`plx_poll`、
  v3 的条件唤醒、超时边界、零长度与最大 payload、固定容量背压，以及 `run_perf.sh`/`run_topology.sh` 冒烟。
- v0.3.0 已覆盖：150 个独立订阅进程的单 topic 扇出、60 s 四写四读小环压力、异常退出后的等待位与 claim 回收（见 [验证记录](verification.md)）。
- 未覆盖：超过 60 s 的长时间并发、daemon 崩溃恢复、恶意客户端、`mmap`/`flock` 故障注入和生产容量验收；
  这些仍不能由当前 demo/测试证明。

## 6. 历史静态评审遗留项（已关闭）

`main` 时代曾有一轮针对 epoll / io_uring 后端的静态评审，列出 14 条问题。本分支裁剪时
epoll 对照实现（`backend_epoll.c`，含 AF_UNIX 数据面、端点目录缓存与 inotify）与
io_uring 历史实现已整体删除，上述条目讨论的代码不再存在于仓库中，因此无需逐条复核：

- 与 epoll 批量接收、端点缓存、inotify 失效、多端点部分成功相关的 10 条随 `backend_epoll.c` 一并移除；
- 与 io_uring CQE 回收、批量顺序和内核版本相关的 4 条早在共享内存重写时即已不适用。

如果将来重新引入第二条数据面，应在新实现上重新做静态评审，而不是沿用旧结论。
