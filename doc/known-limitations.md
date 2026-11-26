# 当前版本已知限制

本文对应 `epoll` 分支：数据面只有 AF_UNIX 数据报 + epoll 一个后端，
`plx_topic_init` 保留为参数校验空操作。所列内容是明确的阶段边界，
不代表已经通过实机并发验收。

## 1. 端点与目录缓存

1. 订阅端点是 `/tmp/plx-<uid>/<topic-hash>/<pid>-<sequence>` 下的独立 socket 文件，
   订阅者异常退出（尤其 `SIGKILL`）会留下死端点。
2. 残留/死端点会持续拖慢该 topic 的发布。`plx_epoll_send` 把 `ECONNREFUSED` 与 `ENOENT`
   一并当作成功（`src/lib/backend_epoll.c:943`），`plx_cache_rebuild` 又不探活、
   直接把 topic 目录里所有非 `.` 开头项收为端点（`src/lib/backend_epoll.c:625-636`），
   于是被 `SIGKILL` 掉的订阅者留下的 socket 文件会一直留在端点列表里，
   每次发布都要为它白付一次 `sendto`。
   实测同一 topic 上 1 个活端点 + 8 个死端点时 128,350 pps，
   清理死端点后 685,980 pps（5.2×）。
   这是后端的真实运维风险：该 topic 会随死端点累积而持续变慢，
   且重启订阅者也不会自愈。
   缓解手段：订阅进程必须优雅退出（`SIGTERM` 走 `plx_unsubscribe`），
   或由库侧在缓存重建时探活（`connect` 探测 / `kill(pid, 0)`）
   并在收到 `ECONNREFUSED` 时逐出该端点。
   压测工具 `perf/script/run_topology.sh` 在每轮开始前调用
   `cleanup_stale_endpoints()`（`:317` 定义、`:346` 由 `cleanup_stale` 包装、
   `:750` 每轮调用）清理遗留端点；
   `perf/script/run_perf.sh` 不含这一步，用它测得的数据同样需要先手工清理。
   任何 epoll 性能数据都必须注明"测量前已清理 stale endpoint"。
3. 缓存槽按 topic 目录动态扩容（初始 8 个），topic 很多时不回收槽位，
   进程生命周期内只增不减。
4. 无 inotify 时仅比较目录元数据；在时间戳粒度较粗的文件系统上，
   同一时间片内的成员变化可能漏检。

## 2. 发布语义与背压

1. 多 endpoint 非阻塞发布可能部分成功；调用方直接重试会让已成功的端点收到重复消息，
   当前协议没有消息 ID、去重或 ACK。
2. 某个端点接收队列满时 `plx_pub` 返回 `PLX_ERR_AGAIN`，其余端点仍会收到本条消息。
3. `plx_pub` 返回 `PLX_OK` 只表示本机发送路径未报错，不表示对端已执行回调。
4. 没有历史消息缓存：发布早于订阅完成时数据不会补投。

## 3. 并发与事件

1. 回调内禁止 close、unsubscribe 和递归 poll；批量接收循环没有延迟销毁或重入保护。
2. 同一上下文的 `plx_poll` 不得与其他线程的 `plx_unsubscribe`/`plx_close` 并发。
3. 内部无锁，建议一个上下文只在一个线程中使用。

## 4. 验证边界

- GitHub Action 只在 commit message 第二行起有独立行 `action: debug` 时触发
  （或手动 `workflow_dispatch`），验证的是编译、产物和 `script/run_demo.sh`，
  不等于并发、协议交互或异常路径验收。
- 本工作区已在 16 vCPU Linux 容器（Ubuntu 6.8、GCC 15.2）完成 epoll 构建、
  demo 与 perf 冒烟；epoll 的拓扑压测数据见
  [`doc/perf-topology-report.md`](perf-topology-report.md)（原始测量在 `share-memory`
  分支完成，本分支只保留 epoll 部分）。该记录不写死提交哈希，
  避免文档与分支 HEAD 对不上。
- 已覆盖：编译与 `run_demo.sh`、`perf/script/run_perf.sh` 单写者单订阅者多 topic、
  `perf/script/run_topology.sh` 多写者/多订阅者拓扑。
- 未覆盖：多进程长时间并发、异常退出后的端点清理、恶意客户端、
  socket/文件系统故障注入和生产容量验收；这些仍不能由当前 demo/测试证明。

## 5. 历史静态评审遗留项（来自 main）

`main` 分支上曾有一轮针对 epoll 后端的静态评审，列出 14 条问题。
本节按本分支当前代码（审查基线 `ffb564e`，删除共享内存后端后行号整体前移 2 行）
逐条复核，不照抄当时的结论。判定依据均指向当前源码行号。

### 5.1 逐条现状

| # | main 中的问题 | 当前状态 | 现码依据 |
| --- | --- | --- | --- |
| 1 | epoll 批量接收可能丢弃已经出队的数据报 | 已修复 | `backend_epoll.c:1024-1033` 先用 `PLX_POLL_BATCH - handled` 计算剩余可处理量并钳到 8，再 `recvmmsg`，不再超取 |
| 2 | io_uring 批量接收错误路径未完整回收 CQE | 不再适用 | io_uring 后端与其后的共享内存后端均已裁剪，本分支只保留 epoll |
| 3 | 批量回调返回后继续使用上下文；回调内关闭/退订 | 仍存在 | `backend_epoll.c:1044-1056` 批量循环直接调用帧处理，无延迟销毁或重入保护；`plexus.c:127`、`:280` 注释明确禁止回调内 close/unsubscribe/递归 poll |
| 4 | 无 inotify 时失效缓存反复扩容并用旧端点名单 | 已修复 | `backend_epoll.c:1174-1179` 缓存未命中时先 `plx_cache_find` 命中就 `plx_cache_slot_clear`，再 `plx_cache_select`；后者只返回空闲槽或翻倍扩容 |
| 5 | watch 建立后扫描失败复用错监听 | 部分修复 | `plx_cache_watch_add`（`:393-397`）失败时不置 `watch_active`；但 `plx_cache_rebuild`（`:611-623`）在 watch 已建立后 `opendir` 失败只返回 `PLX_ERR_IO`，未清槽，`watch_active` 仍为真 |
| 6 | 扫描期间目录事件导致静默跳过或旧名单 | 仍存在 | `plx_cache_rebuild`（`:655-663`）二次 drain 命中变化时 `free(fresh.items)` 并返回 `PLX_ERR_AGAIN`；调用方 `plx_backend_pub`（`:1185-1189`）不重试，直接把这轮当成背压 |
| 7 | io_uring 与文档声明的最低内核版本不兼容 | 不再适用 | io_uring 后端已整体移除，不再有此版本约束 |
| 8 | io_uring 批量接收无充分顺序与重入保证 | 不再适用 | io_uring 后端已整体移除 |
| 9 | 非阻塞多 endpoint 发布部分成功、重试重复投递 | 仍存在（既定语义） | `backend_epoll.c:1208-1221` 逐端点发送、保留首个错误、继续其余端点；`plx_epoll_send`（`:918-953`）把 `ENOENT`/`ECONNREFUSED` 当成功、`EAGAIN` 返回 `PLX_ERR_AGAIN` |
| 10 | 无 watch 时目录元数据比较不能可靠检测全部变化 | 仍存在但已缓解 | `plx_cache_match`（`:343-352`）仍只比较 `st_dev/st_ino/st_size/st_mtim/st_ctim`；但只在 `watch_active == false` 时走该路径（`:1168-1172`） |
| 11 | inotify 读取 `EINTR` 被误当队列溢出 | 已修复 | `plx_cache_drain_events`（`:440-449`）对 `EINTR` 直接 `continue`，只有非 `EAGAIN`/`EWOULDBLOCK` 才置 `overflow` |
| 12 | io_uring 失败隔离保留资源到进程退出 | 不再适用 | io_uring 后端已整体移除 |
| 13 | 内部注释和部分返回值处理与实现不一致 | 部分修复 | 两处 `plx_cache_drain_events` 调用（`backend_epoll.c:609`、`:656`）仍未加 `(void)` 也未接收返回值；发布函数注释已在裁剪时改为"不阻塞等待接收方消费"（`:1102`），此项已修。其余批量/SQE 相关注释随重写消失 |
| 14 | CI 和 demo 不能覆盖上述边界 | 仍存在 | `.github/workflows/debug.yml` 只做编译、产物检查与 `run_demo.sh`，不跑 perf 回归；`script/run_demo.sh` 是单次演示，不覆盖缓存竞态 |

### 5.2 汇总

- 已修复 3 条：1、4、11。
- 不再适用 4 条：2、7、8、12（io_uring 与共享内存后端均已裁剪）。
- 部分修复 2 条：5、13。
- 仍存在 3 条：3、6、9（其中 9 是既定语义限制，已在第 2 节第 1 条记录）。
- 仍存在但已缓解 1 条：10。
- 测试保障缺口 1 条：14。

第 1～3 节描述当前仍然有效的运行时边界，本节描述 `main` 时代那份清单的现状判定；
其中第 3、9 条与第 2、3 节重复出现，属有意交叉引用，便于两处读者互相定位。
