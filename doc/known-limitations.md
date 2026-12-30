# 实验边界

测试环境为 Linux x86-64。使用同一协议版本并在 daemon 重启后重建上下文。每个上下文建议限单线程使用。只保留最新值。大对象需要四倍申请容量的虚拟地址空间，受文件描述符和实际内存限制。

---

<details>
<summary>历史归档 · v0.3.1 / v14（旧版行为和命令）</summary>

# 当前版本已知限制

本文对应 Plexus **v0.3.1**（协议 **v14**：daemon 全局 arena + 固定 4 槽 SeqLock 池 + 发布者直唤）。
所列内容是明确的阶段边界；实测验收结果见 [验证记录](verification.md)。

## 1. daemon 与区域生命周期

1. daemon 负责分配、初始化及断连回收，不恢复崩溃前的 topic 元数据；重启会清理本协议的旧资源名称并创建新 arena。
2. daemon 正常退出会 `shm_unlink` 全局 arena。已有映射可能暂时可访问，但不构成受支持的离线运行语义。
3. topic 引用归零时逻辑销毁记录并把区域加入空闲链表；当前不主动缩容、不整理碎片，长期碎片化仍可能占用 arena 空间。
4. 全局 arena 上限 1 GiB；topic 数不再固定限制，只受 arena 和系统内存约束。
5. 共享内存不再保存订阅槽与读游标，客户端异常退出不会遗留共享订阅状态；等待位图由 daemon 在连接断开时清位，没有等待者残留；崩溃写者遗留的 `slot_owner` 由 daemon 断连回收（奇数 `seq` 半写槽绝不提升为 active，偶数 `seq` 新版本补推进为 `active_idx`）；暂无租约或主动死亡检测。
6. 控制面 I/O 或协议失败会让上下文失效，必须重新 `plx_open`；旧映射不得继续使用旧连接 ID。
7. 同一上下文的重入或并发 `plx_poll` 返回 `PLX_ERR_BUSY`；读游标不做并发保护。

## 2. topic_init 与容量

1. `max_size` 是整个 topic ring 区域总字节数，不是 payload 大小；调用方必须预留 ring 头和 4 个固定槽位（协议 v14：`sizeof(ring)=448 B`，`sizeof(slot)=4160 B`，最小 `17088 B`，4 KiB 页对齐后 `20480 B`）。
2. 同一 topic 的重复初始化必须使用相同原始 `max_size`，不同大小返回 `PLX_ERR_INVAL`。
3. 协议 v14 每个 topic 固定只有 **4 个 SeqLock 槽位**（1 个 active + 3 个可抢占槽）；传更大的 `max_size` 不会增加槽数，多余空间当前未利用。
4. 未 init 的发布/订阅返回 `PLX_ERR_NOTFOUND`。
5. 慢订阅者不会阻塞发布；订阅者只取最新可读值，中间消息可能被覆盖。没有订阅者时仍写入 ring。

## 3. 并发与事件

1. 发布路径与订阅注册/退订都不加锁（无共享订阅槽位）；单 topic 订阅数没有固定上限，约束来自单进程单上下文 64 个订阅、daemon 256 条控制连接和系统资源。
2. 发布端以 `seq_cst` 递增 `doorbell` 后检查等待位图，非空时直接 `FUTEX_WAKE(INT_MAX)`。单 topic 高扇出、或许多 topic 同时高频发布时，唤醒的内核开销可能限制写入速率；当前没有 daemon 合并回退模式。旧版对照数据不能作为当前协议的性能保证。
3. 回调内禁止 close 和 unsubscribe；回调内重入或跨线程并发 `plx_poll` 返回 `PLX_ERR_BUSY`。
4. 退订只移除本地订阅节点，不释放 topic 映射；`plx_close` 释放本地订阅及映射，没有返回值可报告底层清理错误。
5. 同一上下文的 poll 不得与其他线程的 unsubscribe/close 并发。
6. 多写者同时发布时通过 `ctrl` CAS 抢占非 active 空闲槽；若其余 3 个槽均被暂停或未回收的写者占用，`plx_pub` 返回 `PLX_ERR_BUSY`；即使有空槽，CAS 争用也可能耗尽 `PLX_SHM_CLAIM_RETRIES`（64）次。异常进程、daemon 重启和外部篡改共享元数据不属于本版可恢复场景。
7. 共享 payload 默认使用 `memcpy` 拷贝（定义 `PLX_STRICT_ATOMIC_COPY` 时使用 64 位原子字拷贝）。订阅起点与投递均需验证稳定的 active 槽快照；并发争用下 `plx_subscribe` 可返回 `PLX_ERR_BUSY`。

## 4. 控制面与资源安全

1. 控制 socket 仅做本机同 UID 的固定消息协议，不包含跨节点认证或 TLS。
2. `PLXD_CONTROL_TIMEOUT_SEC` 只限制客户端控制 socket 的发送/接收等待，不覆盖所有可能阻塞的 mmap 操作。
3. daemon 顺序处理控制连接，慢客户端会影响其他 init 请求；业务 pub/poll 不经过该控制循环。
4. 客户端按 API 只映射 daemon 返回区域，但本版本不把共享内存边界解释为对恶意进程的内存安全沙箱。
5. `mmap`、`shm_open`、控制 socket 和 futex 的故障注入仍需 Linux 实机覆盖；数据面已不再使用 `flock`。

## 5. 验证边界

- GitHub Action 只在 commit message 第二行起出现独立行 `action: debug`（或手动触发）时运行，
  当前验证严格编译、产物、`script/run_demo.sh` 与 perf 工具构建，不等于并发、协议交互或异常路径验收。
- **历史记录**：v13 的功能回归与 `direct` / `adaptive` 对照矩阵见 [验证记录](verification.md)；v14 不再提供 `adaptive`。
- **未覆盖**：历史性能矩阵不是 v14 验收；最近一次验证以验证记录中标明的协议版本为准。超过 60 s 的长时间并发 soak、daemon 崩溃恢复、恶意客户端、`mmap`/`futex` 故障注入和生产容量验收。

</details>
