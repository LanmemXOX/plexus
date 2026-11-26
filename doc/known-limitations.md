# 当前版本已知限制

本文对应 daemon 全局 arena + 固定 topic 区域初版。所列内容是明确的阶段边界，不代表已经通过实机并发验收。

## 1. daemon 与区域生命周期

1. daemon 只负责分配和初始化，不恢复崩溃前的 topic 元数据；重启会清理旧名称并创建新 arena。
2. daemon 正常退出会 `shm_unlink` 全局 arena。已有映射可能暂时可访问，但不构成受支持的离线运行语义。
3. 单个 topic 在 daemon 生命周期内不回收、不缩容、不扩容；长期创建不同 topic 会持续占用 arena 空间。
4. 全局 arena 上限 1 GiB；topic 数不再固定限制，只受 arena 和系统内存约束。
5. 客户端异常退出可能遗留 ACTIVE 订阅槽和陈旧游标，导致容量耗尽；暂无租约、死亡检测或自动剔除。

## 2. topic_init 与容量

1. `max_size` 是整个 topic ring 区域总字节数，不是 payload 大小；调用方必须预留 ring header 和订阅槽。
2. 同一 topic 的重复初始化必须使用相同原始 `max_size`，不同大小返回 `PLX_ERR_INVAL`。
3. 页对齐可能造成额外分配，但未利用的对齐余量仍属于该固定 topic。
4. 未 init 的 shared memory 发布/订阅返回 `PLX_ERR_NOTFOUND`；epoll 后端为空操作，不施加该共享内存约束。
5. 慢订阅者使 ring 满时返回 `PLX_ERR_AGAIN`。没有订阅者时发布返回 `PLX_OK`，不保存历史消息。

## 3. 并发与事件

1. 初版使用全局 arena `flock` 协调注册和发布；多 topic 之间也会受到独占注册锁影响，后续再拆分。
2. 发布提交后若某个 futex 唤醒失败，接口可能返回 `PLX_ERR_IO`，但消息已经写入；重试可能产生重复消息。
3. 固定 16 个订阅槽，槽满返回 `PLX_ERR_AGAIN`。
4. 回调内禁止 close、unsubscribe 和递归 poll；批量接收与共享游标尚不支持这些重入操作。
5. 显式退订失败会保留公共和后端清理状态，可使用相同 ID 重试；`plx_close` 没有返回值，持续锁或清理系统调用失败时只能尽力释放，本地异常仍可能遗留订阅槽，需由后续正常清理或 daemon 重启处理。
6. 同一上下文的 poll 不得与其他线程的 unsubscribe/close 并发。
7. 多发布者若在前序槽提交前被长期挂起或崩溃，后序消息会等待该槽，形成队首阻塞；异常进程、daemon 重启和外部篡改共享元数据不属于本版可恢复场景。
8. 条件唤醒、cache line 隔离和 payload-only slot 这三项优化没有单独做过消融对比；v3
   整体虽有拓扑压测数据（见 `doc/perf-topology-report.md`），但无法把整体收益归因到
   其中某一项，也不能用设计讨论中的理论数值代替压测。

## 4. 控制面与资源安全

1. 控制 socket 仅做本机同 UID 的固定消息协议，不包含跨节点认证或 TLS。
2. `PLXD_CONTROL_TIMEOUT_SEC` 只限制客户端控制 socket 的发送/接收等待，不覆盖所有可能阻塞的 mmap/flock 操作。
3. daemon 顺序处理控制连接，慢客户端会影响其他 init 请求；业务 pub/poll 不经过该控制循环。
4. 客户端按 API 只映射 daemon 返回区域，但本版本不把共享内存边界解释为对恶意进程的内存安全沙箱。
5. `flock`、`mmap`、`shm_open` 和 futex 的故障注入仍需 Linux 实机覆盖。

## 5. epoll 对照后端

epoll 保留原有 AF_UNIX 数据面与目录缓存。合并后仍有以下边界：

1. `recvmmsg` 批量接收时，若当前批次中某一帧被判定为协议错误，处理流程立即返回，同一批已经出队的其余帧不会再处理。
2. 回调内调用 `plx_close`、`plx_unsubscribe` 或递归 `plx_poll` 时，批量循环没有延迟销毁或重入保护，仍可能访问已释放的上下文。
3. `plx_cache_rebuild` 先建立 watch 再 `opendir`；若 `opendir` 因 `EMFILE`、`EACCES` 等非 `ENOENT` 错误失败，槽位会留下 `valid=false`、`watch_active=true` 的监听，复用到其他 topic 时可能监听错误目录。
4. 无 watch 时仅比较目录元数据；在时间戳粒度较粗的文件系统上，同一时间片内的成员变化可能漏检。
5. 多 endpoint 非阻塞发布可能部分成功；调用方直接重试会让已成功的端点收到重复消息，当前协议没有消息 ID、去重或 ACK。
6. 残留/死端点会持续拖慢该 topic 的发布。`plx_epoll_send` 把 `ECONNREFUSED` 与 `ENOENT`
   一并当作成功（`src/lib/backend_epoll.c:945`），`plx_cache_rebuild` 又不探活、
   直接把 topic 目录里所有非 `.` 开头项收为端点（`src/lib/backend_epoll.c:627-638`），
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
   `cleanup_stale_endpoints()`（`:437` 定义、`:466` 由 `cleanup_stale` 包装、
   `:887` 每轮调用）清理遗留端点；
   `perf/script/run_perf.sh` 不含这一步，用它测得的数据同样需要先手工清理。
   任何 epoll 性能数据都必须注明"测量前已清理 stale endpoint"。

## 6. 验证边界

- GitHub Action 当前主要验证两种宏配置的编译和产物，不等于并发、协议交互或 demo 运行通过。
- 本工作区已在 16 vCPU Linux 容器（Ubuntu 6.8、GCC 15.2）完成两个后端的构建与 demo，并跑通 257/769/1025/1537 topic 扩容测试与 v3 运行时回归；验证日期 2026-11-24，命令与实际输出见 [验证记录](verification.md)。该记录不写死提交哈希，避免文档与分支 HEAD 对不上。
- 已覆盖：两种后端的编译与 `run_demo.sh`、动态 topic 边界上的重复 init/不同 `max_size`/基本 `plx_pub`/`plx_poll`，以及 v3 的条件唤醒、超时边界、零长度与最大 payload、固定容量背压。
- 未覆盖：多进程长时间并发、异常退出/daemon 崩溃恢复、恶意客户端、`mmap`/`flock` 故障注入和生产容量验收；这些仍不能由当前 demo/测试证明。

## 7. 历史静态评审遗留项（来自 main）

`main` 分支上曾有一轮针对 epoll 后端的静态评审，列出 14 条问题。
本节按 `share-memory` 当前代码（审查基线 `980ba54`，v3 文档基线；
已含动态端点缓存、inotify 失效、
非阻塞发布与 `PLX_ERR_AGAIN`、`recvmmsg` 批量接收）逐条复核，
不照抄当时的结论。判定依据均指向当前源码行号。

### 7.1 逐条现状

| # | main 中的问题 | 当前状态 | 现码依据 |
| --- | --- | --- | --- |
| 1 | epoll 批量接收可能丢弃已经出队的数据报 | 已修复 | `backend_epoll.c:1026-1035` 先用 `PLX_POLL_BATCH - handled` 计算剩余可处理量并钳到 8，再 `recvmmsg`，不再超取 |
| 2 | io_uring 批量接收错误路径未完整回收 CQE | 不再适用 | `backend_uring.c` 已重写为共享 ring + futex，无 `IORING_OP_*` / CQE 代码 |
| 3 | 批量回调返回后继续使用上下文；回调内关闭/退订 | 仍存在 | `backend_epoll.c:1046-1058` 批量循环直接调用帧处理，无延迟销毁或重入保护；`plexus.c:127`、`:280` 注释明确禁止回调内 close/unsubscribe/递归 poll |
| 4 | 无 inotify 时失效缓存反复扩容并用旧端点名单 | 已修复 | `backend_epoll.c:1176-1181` 缓存未命中时先 `plx_cache_find` 命中就 `plx_cache_slot_clear`，再 `plx_cache_select`；后者只返回空闲槽或翻倍扩容 |
| 5 | watch 建立后扫描失败复用错监听 | 部分修复 | `plx_cache_watch_add`（`:395-399`）失败时不置 `watch_active`；但 `plx_cache_rebuild`（`:613-625`）在 watch 已建立后 `opendir` 失败只返回 `PLX_ERR_IO`，未清槽，`watch_active` 仍为真 |
| 6 | 扫描期间目录事件导致静默跳过或旧名单 | 仍存在 | `plx_cache_rebuild`（`:657-665`）二次 drain 命中变化时 `free(fresh.items)` 并返回 `PLX_ERR_AGAIN`；调用方 `plx_backend_pub`（`:1187-1191`）不重试，直接把这轮当成背压 |
| 7 | io_uring 与文档声明的最低内核版本不兼容 | 不再适用 | io_uring 后端已整体移除，不再有此版本约束 |
| 8 | io_uring 批量接收无充分顺序与重入保证 | 不再适用 | 同上，共享内存后端不使用 SQ/CQ 批次 |
| 9 | 非阻塞多 endpoint 发布部分成功、重试重复投递 | 仍存在（既定语义） | `backend_epoll.c:1210-1223` 逐端点发送、保留首个错误、继续其余端点；`plx_epoll_send`（`:920-955`）把 `ENOENT`/`ECONNREFUSED` 当成功、`EAGAIN` 返回 `PLX_ERR_AGAIN` |
| 10 | 无 watch 时目录元数据比较不能可靠检测全部变化 | 仍存在但已缓解 | `plx_cache_match`（`:345-354`）仍只比较 `st_dev/st_ino/st_size/st_mtim/st_ctim`；但只在 `watch_active == false` 时走该路径（`:1170-1174`） |
| 11 | inotify 读取 `EINTR` 被误当队列溢出 | 已修复 | `plx_cache_drain_events`（`:442-451`）对 `EINTR` 直接 `continue`，只有非 `EAGAIN`/`EWOULDBLOCK` 才置 `overflow` |
| 12 | io_uring 失败隔离保留资源到进程退出 | 不再适用 | io_uring 后端已移除 |
| 13 | 内部注释和部分返回值处理与实现不一致 | 部分修复 | 两处 `plx_cache_drain_events` 调用（`backend_epoll.c:611`、`:658`）仍未加 `(void)` 也未接收返回值；`:1104` 注释仍写"阻塞等待所选后端完成"，实际已非阻塞。其余批量/SQE 相关注释随重写消失 |
| 14 | CI 和 demo 不能覆盖上述边界 | 仍存在 | `.github/workflows/debug.yml` 只做双后端编译与产物检查，不跑 demo 或回归；`script/run_demo.sh` 是单次演示，不覆盖缓存竞态 |

### 7.2 汇总

- 已修复 3 条：1、4、11。
- 不再适用 4 条：2、7、8、12（io_uring 后端已整体移除）。
- 部分修复 2 条：5、13。
- 仍存在 3 条：3、6、9（其中 9 是既定语义限制，已在第 5 节第 5 条记录）。
- 仍存在但已缓解 1 条：10。
- 测试保障缺口 1 条：14。

第 5 节描述当前仍然有效的运行时边界，本节描述 `main` 时代那份清单的现状判定；
其中第 3、9 条与第 5 节重复出现（第 5 节第 2、5 条），属有意交叉引用，
便于两处读者互相定位。
