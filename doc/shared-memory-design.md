# Plexus daemon 全局共享内存方案（v0.3.0，协议 v12）

## 1. 目标与边界

自 v0.2.0 起，`plexusd` 承担唯一的全局共享内存管理（当前 v0.3.0，协议 v12）：

- daemon 创建全局 POSIX shm arena，并按页扩展；
- 每个 topic 的写入区域由 daemon 分配，记录固定 `offset / region_size / capacity`；
- 新增 `plx_topic_init(plx, topic, max_size)`，首次申请携带整个 topic 区域的总字节上限；
- topic 区域分配后不动态扩容，不在发布路径申请新内存；
- lib 只在 daemon 返回的偏移区域写 ring，业务 payload 不经过 daemon；
- 本分支只保留这一条共享内存数据面，没有编译期后端选择，`plx_topic_init` 是每个
  topic 使用前的必经步骤。

本版本不做 daemon 崩溃后的 topic 恢复、跨节点传输、DPDK 或 eBPF 数据面。

## 2. 进程与数据路径

```text
procTX / procRX
       |
       | plx_topic_init：固定 SEQPACKET 控制请求
       v
    plexusd
       | 创建/扩展全局 arena，返回 offset + region_size + capacity
       |
       v
全局 POSIX shm：/plx-<uid>-arena-v12
       |
       +-- 第 0 页：arena header
       +-- topic A：固定页范围，ring header + slots
       +-- topic B：固定页范围，ring header + slots

初始化完成后：
TX --原子预留/写槽/release 提交--> topic ring --acquire 读取--> RX
daemon --FUTEX_WAKE(doorbell)--------------------------------> RX
RX 空调用路径 --FUTEX_WAIT--> 睡眠
```

daemon 不读取、写入或转发业务帧。控制 socket 只携带 topic 名称和 `max_size`，响应只携带分配元数据。

## 3. 公共 API

```c
int plx_topic_init(plx_ctx_t *plx, const char *topic, size_t max_size);
```

`max_size` 是该 topic **整个 ring 区域的总字节数**，包含 ring header 和消息槽，不是单条 payload 大小。

规则：

1. shared memory 后端发布或订阅前，必须对相同 topic 成功执行 `plx_topic_init`；
2. 同一进程上下文重复初始化同一 topic 时，`max_size` 必须一致；
3. 不同进程重复初始化由 daemon 做幂等处理，原始 `max_size` 不一致返回 `PLX_ERR_INVAL`；
4. daemon 按页向上取整，额外对齐空间也属于该 topic 的固定区域；
5. 未初始化就发布或订阅返回 `PLX_ERR_NOTFOUND`；
6. 区域只分配一次；空间不足通过覆盖旧值和“订阅者只取最新值”语义体现，不动态扩展。

demo 中 TX 和 RX 都使用 `64 * 1024` 字节初始化 `demo.basic` 和 `demo.second`。

## 4. 全局 arena 与 topic 布局

共享定义位于 `src/lib/shm_protocol.h`，daemon 与 lib 使用同一份布局。

### 4.1 arena header

第 0 页保留给 `plxd_arena_header_t`：

- `magic / version / header_size / page_size`：识别布局；
- `mapped_size`：当前按页扩展后的文件大小；
- `max_size`：全局上限 1 GiB；
- `topic_count`：已经分配的固定 topic 数。

第一个 topic 从第 1 页开始，后续区域连续、页对齐、不重叠。

### 4.2 topic ring

每个 topic 区域包含：

- `plx_shm_ring_t`：完整 topic、FNV-1a 64 哈希、固定区域大小、消息容量、`reserve_pos` / `committed_pos`、门铃、通知统计与 256 bit 等待位图；
- `plx_shm_slot_t[]`：独占 claim、payload 长度和固定 4096 字节 payload（按 64 位原子字读写）；
- 协议 v10 起共享内存不再保存任何订阅者状态：读游标由每个订阅在进程本地维护，
  topic 已在 ring 中唯一确定，不再为每条消息重复写入。

容量由 daemon 固定计算：

```text
capacity = (region_size - sizeof(plx_shm_ring_t)) / sizeof(plx_shm_slot_t)
```

至少容纳 2 个消息槽。最大 topic 字符串 64 字节，单条 payload 仍为 4096 字节。

## 5. 分配协议

控制面使用当前用户的 `AF_UNIX SOCK_SEQPACKET`：

- socket：`/tmp/plx-<uid>-daemon-v12.sock`；
- 单例锁：`/tmp/plx-<uid>-daemon-v12.lock`；
- arena：`/plx-<uid>-arena-v12`。

v5 起控制连接改为进程级长连接，与旧版“每 topic 一次连接”不兼容；切换前必须停止旧客户端和 daemon。

请求包含 magic、版本、结构大小、操作码、完整 topic 和 `max_size`。响应包含状态、偏移、页对齐区域大小、容量和连接 ID。
同一进程的一条控制连接可连续发送多个注册请求，topic 数与连接数无关。

daemon 顺序执行：

1. 校验协议、topic 终止与尾部零填充、最小布局和全局上限；
2. 若 topic 已存在，检查 `max_size` 一致；同一会话只记录一次引用；
3. 否则从 `arena_used` 分配页对齐区域；
4. `ftruncate` 扩展全局文件并更新 daemon 自己的 mmap；
5. 只初始化新 topic 的 ring 元数据，release 发布 `PLX_SHM_RING_READY`；
6. 保存 topic 记录、增加引用，并把记录编号加入该会话；
7. 连接关闭或客户端退出时，释放该会话的全部 topic 引用；
8. 引用归零时逻辑销毁 topic：移除哈希索引和记录，`arena header` 的 `topic_count` 递减；
   区域加入空闲链表，后续分配优先复用。

lib 在首次 topic_init 时建立控制连接并在上下文生命周期内复用；收到响应后打开全局 arena，
按返回偏移 mmap 一次并加入上下文 topic 缓存。后续发布只遍历该缓存，不再 `shm_open` 或 `mmap`。

## 6. 并发与事件

### 6.1 注册与发布

v0.1.8 起发布路径不再加 `flock`：发布者只做原子预留、写槽、release 提交和门铃写入。协议 v10 起订阅注册/退订也不加锁：共享内存中没有需要互斥分配的槽位，新订阅者以注册瞬间的 `committed_pos` 作为本地初始游标，配合 claim 校验，不需要发布者参与。

订阅绑定只有进程本地状态：

```text
binding = { topic 区域指针, cursor（本地读游标） }
```

新订阅者从当前 `committed_pos` 开始，不接收历史消息，也不读未提交位置；退订只释放本地绑定，不释放或重用 topic 区域。
订阅数因此不再受固定槽位限制，也不会因为进程异常退出遗留共享状态。

### 6.2 发布

1. 查找已初始化 topic 缓存；
2. 原子推进 `reserve_pos` 预留一个逻辑写位置，不读取订阅者游标、不做容量背压；
3. 按 `position % capacity` 定位消息槽，读取当前 claim；
4. 只有“槽位没有写者、槽内位置早于本次位置、且槽内位置早于 `committed_pos`”时，
   才用 CAS 置 `WRITING | owner | (position + 1)` 独占该槽；否则换一个新位置重试
   （最多 `PLX_SHM_PUB_ATTEMPTS` 次，仍失败返回 `PLX_ERR_BUSY`）；
   三重条件分别保证写入独占、暂停写者不回写绕环新数据、最后一个已提交样本不被覆盖；
5. release fence 后按 64 位原子字写入 payload，再写 `payload_len`；
6. 清 `WRITING` 提交槽位，然后以 CAS 单调推进 `committed_pos`（`max` 语义，乱序完成不回退）；
7. release 递增 topic 级 `wake_seq`（仅作 publishes 统计）并递增真正的 futex 等待字
   `doorbell`，再置 `dirty = 1`；不遍历订阅者、不调用 futex；
   发布热路径没有 `flock`、没有全局锁，也没有系统调用；
8. 没有订阅者也写入 ring；订阅者只取最新可读值。

不变式：

- 预留位置不代表可见，读者只看 `committed_pos`；
- 槽位归属由 claim 的位置字段单调递增，暂停写者恢复后无法覆盖更新一圈的数据；
- 最后一个已提交样本（`committed_pos - 1`）所在槽不会被覆盖；没有可用槽时有界返回 `PLX_ERR_BUSY`；
- 写者崩溃时 daemon 在断连时回收：仍 `WRITING` 的槽清成空槽（绝不提升半写数据），
  已完成但未推进的槽补推进 `committed_pos`，并对该连接持有的 topic 先递增 `doorbell` 再做一次兜底 `FUTEX_WAKE`
  （不改 `wake_seq`，不污染 publishes 计数），避免“已推进未置 dirty 就被杀”造成的永久等待；
- 慢读者不产生背压，只会让最新值覆盖更快。

### 6.3 接收

`plx_poll` 先读取 `committed_pos`，如果订阅本地游标还没有消费到最新位置，就读取 `committed_pos - 1` 对应的最新槽；acquire 校验 claim（无 `WRITING` 且位置匹配）后按 64 位原子字把 payload 复制到本地，再二次校验 claim，确认未被覆盖后同步执行回调，最后把本地游标推进到当前 `committed_pos`。因此订阅者只取最新值，不逐条补发中间消息，也不会读到未提交位置。topic 指针使用当前订阅条目的完整 topic，生命周期仍仅覆盖回调。单次最多处理 `PLX_POLL_BATCH` 条；扫描起点按订阅轮转，避免前序订阅长期有数据时后排订阅饥饿；一旦交付过数据立即返回，不再补扫，也不再进入阻塞等待。

空 ring 时订阅者先在 topic 的等待位图上置本连接的 bit（每个去重 ring 独立置位），读取 `doorbell` 作为 expected，再次检查所有订阅，然后等待门铃：单 topic 用 `FUTEX_WAIT`（相对超时），多 topic 用 `futex_waitv`（绝对截止时间，clockid 必须传 `CLOCK_MONOTONIC`），等待字统一为 `doorbell`；所有退出路径都会清位。同一上下文的重入与并发 `plx_poll` 由原子 guard 拒绝并返回 `PLX_ERR_BUSY`。EAGAIN 表示等待期间门铃已变化，EINTR 使用原单调时钟截止点重试。控制面 I/O 失败会让上下文失效并清空连接 ID，必须重新 `plx_open`。

daemon 按通知模式扫描全部 active topic：先只读 `dirty`（干净 topic 不做 RMW），
变脏才 exchange，若等待位图非空则对 `ring.doorbell` 执行一次 `FUTEX_WAKE(INT_MAX)`，
并累计 `notify_count` / `wake_calls`。等待位图按连接 ID 置位，daemon 在连接断开时先清位再复用连接 ID，因此不存在计数残留；`plx_topic_stats.waiters` 返回位图 popcount。写者崩溃遗留的 `WRITING` claim 同样在断连时回收（统计项 `reclaimed_slots`），断连兜底唤醒会先递增 `doorbell` 再唤醒，避免读者“已扫描未入睡”时丢唤醒。默认 adaptive：无等待者或高 fanout 时用 200µs 窗口，低 fanout（≤32 waiters）时缩短到 50µs；immediate / spin / timed 通过 `PLXD_NOTIFY_MODE` 选择。因此同一 topic 在一个扫描窗口内只产生一次唤醒，订阅者数量不再线性放大发布路径成本。

当前仍是“应用 payload → 共享槽”的一次复制，不含应用缓冲区 loan，也不宣称端到端零拷贝。回调内不得调用 `plx_unsubscribe` 或 `plx_close`；回调内重入或跨线程并发 `plx_poll` 返回 `PLX_ERR_BUSY`，其他线程也不得与同一上下文的 poll 并发执行 unsubscribe/close。

## 7. 生命周期

- `plx_close` 释放本地订阅绑定、所有 topic 映射和 arena fd；
- 客户端不得 `shm_unlink` 全局 arena；
- daemon 正常退出时关闭控制 socket、解除 arena 名称并释放锁；
- daemon 重启视为新实例：清理旧名称并重新分配，不恢复旧 topic；
- topic 引用归零后区域进入空闲链表并可复用；客户端按 `generation` 拒绝复用后的陈旧映射；
- 已映射客户端在 daemon 异常退出后可能暂时继续访问旧页，但这不是受支持的恢复语义。

## 8. 当前限制

- 全局 arena 上限 1 GiB；topic 数由 arena 和系统内存约束，不设固定数量上限；
- 单 topic 订阅数不再有固定槽位上限；单进程单上下文最多 64 个订阅；
- 空闲区域只复用，不主动缩容、不整理碎片；
- 不支持 daemon 崩溃恢复；客户端异常退出由 daemon 在断连时清等待位并回收 claim，但不做租约或死亡检测；
- 发布与订阅路径都已无 `flock`；等待位图由 daemon 在断连时清位，不存在计数残留；
- 多发布者预留后若被长期挂起，它占用的槽在绕环后会被其他写者绕开；若 ring 只剩被占用槽，
  `plx_pub` 返回 `PLX_ERR_BUSY` 而不是阻塞；崩溃写者的 claim 由 daemon 断连回收；
- 预留但未提交的位置会形成空洞：读者不会读它，但 `committed_pos` 只能越过它前进，
  因此该位置上的消息永久丢失（最新值语义下可接受）；
- 本轮只做 topic 门铃、daemon 合并唤醒、cache line 隔离和 payload-only slot；未做全局忙轮询、per-publisher lane、DPDK、eBPF 或 loan API；
- 通知窗口可通过 `PLXD_NOTIFY_MODE` / `PLXD_NOTIFY_INTERVAL_US` 调整，尚无按 topic 独立配置；
- 性能数据来自本机容器实测（见 `doc/verification.md`），尚无 GitHub Action 压测证据；不能引用设计会话中的理论延迟作为本项目实测值；
- 共享 ring 不支持跨节点，daemon 也不是跨节点转发进程；
- 回调内禁止 close 和 unsubscribe；回调内重入或并发 `plx_poll` 返回 `PLX_ERR_BUSY`。

## 9. 后续优化方向（仅记录，不实现）

- 订阅者缓存批量唤醒、NUMA/huge page 和页预分配策略；
- 带租约的订阅者回收、daemon 元数据持久化和安全恢复；
- eBPF 只作为控制面/网络可观测性参考，不能加速本地共享 ring 的用户态复制；
- DPDK 只在未来 NIC/跨节点数据面评估，不是本机共享内存前置依赖。

## 10. 验收建议

GitHub Action 编译单一配置并运行 `script/run_demo.sh`。Linux 实机应验证：

1. daemon 单例和重复启动；
2. RX 在单个上下文中 init/subscribe 两个 topic、TX 同大小 init/pub，分别收到精确 `hello` 和 `world`；
3. 未 init 发布/订阅返回 `PLX_ERR_NOTFOUND`；
4. 相同 topic 不同 `max_size` 返回 `PLX_ERR_INVAL`；
5. 多 topic 的偏移页对齐、区域不重叠、重复 init 不重置消息；
6. 多发布者、多订阅者、慢订阅者和容量边界；
7. daemon 正常/异常退出后的明确行为。
