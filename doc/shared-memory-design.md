# Plexus daemon 全局共享内存方案（v0.1.10）

## 1. 目标与边界

v0.1.10 把原先空置的 `plexusd` 用于唯一的全局共享内存管理：

- daemon 创建全局 POSIX shm arena，并按页扩展；
- 每个 topic 的写入区域由 daemon 分配，记录固定 `offset / region_size / capacity`；
- 新增 `plx_topic_init(plx, topic, max_size)`，首次申请携带整个 topic 区域的总字节上限；
- topic 区域分配后不动态扩容，不在发布路径申请新内存；
- lib 只在 daemon 返回的偏移区域写 ring，业务 payload 不经过 daemon；
- 本分支只保留这一条共享内存数据面，没有编译期后端选择，`plx_topic_init` 是每个
  topic 使用前的必经步骤。

v0.1.10 不做 daemon 崩溃后的 topic 恢复、区域回收复用、跨节点传输、DPDK 或 eBPF 数据面。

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
全局 POSIX shm：/plx-<uid>-arena-v6
       |
       +-- 第 0 页：arena header
       +-- topic A：固定页范围，ring header + slots
       +-- topic B：固定页范围，ring header + slots

初始化完成后：
TX --原子预留/写槽/release 提交--> topic ring --acquire 读取--> RX
TX --FUTEX_WAKE-----------------------------------------------> RX
RX 空调用路径 --FUTEX_WAIT--> 睡眠
```

daemon 不读取、写入或转发业务帧。控制 socket 只携带 topic 名称和 `max_size`，响应只携带分配元数据。

## 3. 公共 API

```c
int plx_topic_init(plx_ctx_t *plx, const char *topic, size_t max_size);
```

`max_size` 是该 topic **整个 ring 区域的总字节数**，包含 ring header、订阅槽和消息槽，不是单条 payload 大小。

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
- `max_size`：v0.1.10 全局上限 1 GiB；
- `topic_count`：已经分配的固定 topic 数。

第一个 topic 从第 1 页开始，后续区域连续、页对齐、不重叠。

### 4.2 topic ring

每个 topic 区域包含：

- `plx_shm_ring_t`：完整 topic、FNV-1a 64 哈希、固定区域大小、消息容量、16 个订阅槽、写位置；
- `plx_shm_slot_t[]`：release/acquire 序列号、payload 长度和固定 4096 字节 payload；
- 订阅者的注册状态、读游标、等待状态和发布写位置按 64 字节 cache line 隔离。topic 已在 ring 中唯一确定，不再为每条消息重复写入。

容量由 daemon 固定计算：

```text
capacity = (region_size - sizeof(plx_shm_ring_t)) / sizeof(plx_shm_slot_t)
```

至少容纳 2 个消息槽。最大 topic 字符串 64 字节，单条 payload 仍为 4096 字节。

## 5. 分配协议

控制面使用当前用户的 `AF_UNIX SOCK_SEQPACKET`：

- socket：`/tmp/plx-<uid>-daemon-v6.sock`；
- 单例锁：`/tmp/plx-<uid>-daemon-v6.lock`；
- arena：`/plx-<uid>-arena-v6`。

v5 起控制连接改为进程级长连接，与旧版“每 topic 一次连接”不兼容；切换前必须停止旧客户端和 daemon。

请求包含 magic、版本、结构大小、操作码、完整 topic 和 `max_size`。响应包含状态、偏移、页对齐区域大小和容量。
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

v0.1.8 起发布路径不再加 `flock`：发布者只做原子预留、写槽、release 提交和门铃写入。订阅槽注册/退订仍使用 `flock(arena_fd, LOCK_EX)`，用于串行化槽位分配；新订阅者以注册瞬间的 `write_pos` 作为初始游标，配合 slot sequence 校验，不需要发布者参与加锁。

订阅槽状态为：

```text
FREE -> REGISTERING -> ACTIVE
```

新订阅者从当前 `write_pos` 开始，不接收历史消息。退订只释放订阅槽，不释放或重用 topic 区域。

### 6.2 发布

1. 查找已初始化 topic 缓存；
2. 原子推进 `write_pos` 预留下一个逻辑写位置，不读取订阅者游标、不做容量背压；
3. 按 `position % capacity` 定位消息槽；
4. 先把 `slot.sequence` 置为 `WRITING | (position + 1)`，再写 payload 和 payload 长度；
5. release 写 `slot.sequence = position + 1`；
6. release 递增 topic 级 `wake_seq` 并置 `dirty = 1`，不遍历订阅者、不调用 futex；
   发布路径没有 `flock` 或其他系统调用；
7. 没有订阅者也写入 ring；订阅者只取最新可读值。

### 6.3 接收

`plx_poll` 先读取 `write_pos`，如果订阅者还没有消费到最新位置，就读取 `write_pos - 1` 对应的最新槽；acquire 校验 slot sequence 后把 payload 复制到本地，再二次校验 sequence，确认未被覆盖后同步执行回调，最后把订阅游标推进到当前 `write_pos`。因此订阅者只取最新值，不逐条补发中间消息。topic 指针使用当前订阅条目的完整 topic，生命周期仍仅覆盖回调。单次最多处理 `PLX_POLL_BATCH` 条。

空 ring 时订阅者先递增 topic 的 `waiter_count`，读取 `wake_seq` 作为 expected，再次检查所有订阅，然后对 `ring.wake_seq` 执行 `FUTEX_WAIT`；退出等待路径时递减 `waiter_count`。EAGAIN 表示等待期间门铃已变化，EINTR 使用原单调时钟截止点重试。

daemon 按通知模式扫描全部 active topic：对 `dirty` 做 exchange，若变脏且 `waiter_count > 0`，对 `ring.wake_seq` 执行一次 `FUTEX_WAKE(INT_MAX)`，并累计 `notify_count` / `wake_calls`。默认 adaptive：无等待者或高 fanout 时用 200µs 窗口，低 fanout（≤32 waiters）时缩短到 50µs；immediate / spin / timed 通过 `PLXD_NOTIFY_MODE` 选择。因此同一 topic 在一个扫描窗口内只产生一次唤醒，订阅者数量不再线性放大发布路径成本。

当前仍是“应用 payload → 共享槽”的一次复制，不含应用缓冲区 loan，也不宣称端到端零拷贝。回调不得调用 `plx_poll`、`plx_unsubscribe` 或 `plx_close`；其他线程也不得与同一上下文的 poll 并发执行这些生命周期操作。

## 7. 生命周期

- `plx_close` 释放订阅槽、所有 topic 映射和 arena fd；
- 客户端不得 `shm_unlink` 全局 arena；
- daemon 正常退出时关闭控制 socket、解除 arena 名称并释放锁；
- daemon 重启视为新实例：清理旧名称并重新分配，不恢复旧 topic；
- topic 引用归零后区域进入空闲链表并可复用；当前没有代际标识，复用边界依赖引用计数和正常关闭；
- 已映射客户端在 daemon 异常退出后可能暂时继续访问旧页，但这不是受支持的恢复语义。

## 8. v0.1.10 限制

- 全局 arena 上限 1 GiB；topic 数由 arena 和系统内存约束，不设固定数量上限；
- 每 topic 固定 16 个订阅槽；
- 空闲区域只复用，不主动缩容、不整理碎片；
- 不支持 daemon/client 崩溃恢复和异常订阅者自动剔除；
- 发布路径已无 `flock`；订阅槽注册/退订仍使用 arena 独占锁，后续可按 topic 拆分；
- 多发布者预留后若在前序槽提交前被长期挂起或崩溃，后序消息不会越过它交付，仍会形成队首阻塞；
- 本轮只做 topic 门铃、daemon 合并唤醒、cache line 隔离和 payload-only slot；未做全局忙轮询、per-publisher lane、DPDK、eBPF 或 loan API；
- 通知窗口可通过 `PLXD_NOTIFY_MODE` / `PLXD_NOTIFY_INTERVAL_US` 调整，尚无按 topic 独立配置；
- 性能优化尚无本机或 Action 压测证据，不能引用设计会话中的理论延迟作为本项目实测值；
- 共享 ring 不支持跨节点，daemon 也不是跨节点转发进程；
- 回调内禁止 close、unsubscribe 和递归 poll。

## 9. 后续优化方向（仅记录，不实现）

- 按 topic 分锁、订阅者缓存批量唤醒、NUMA/huge page 和页预分配策略；
- 带租约的订阅者回收、daemon 元数据持久化和安全恢复；
- 区域 free list 与代际标识，支持安全复用；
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
