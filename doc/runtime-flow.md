# v0.31.0 运行流程

```text
plexusd
  ├─ 读取启动配置与本机配额 → 检查入网开关和设备
  ├─ 单例锁 → data arena 与 meta → 控制 socket → poll
  │     ├─ 接收显式初始化或首次写入请求 → 校验并登记 → 传递描述符
  │     ├─ 订阅登记、SET 入队、回调确认与释放写入资格
  │     └─ 断连 → 回收 owner、兴趣位、读者位和等待位 → 释放引用
  └─ 可选工作线程 → 打开 UDP 或 DPDK → 建立私有客户端映射 → eventfd 通知就绪
        ├─ HELLO / WELCOME → 对等准入或 ADMIT / GRANT → 成员视图 → OFFER 登记新名称 → FILTER / FILTER_ACK 登记与 PUB 起点
        ├─ SET → 目标 daemon 保存完整消息和订阅清单 → SET_ACK
        ├─ 探测各路径 → 直连、指定中继或基于拓扑表选择下一跳 → 更新出口预算与发送间隔
        ├─ 发送周期及预算允许 → 按兴趣与优先级采样 → 检查年龄与聚合期限 → 限长打包 → 按下一跳发送
        ├─ 接收 → 版本与会话校验 → 本机镜像发布 → 发布者直唤
        ├─ 动态路由空闲 → 可选回收 → SLOTS 通知对端 → 新一轮登记
        └─ 到期 → 撤销授权与过滤 → 重新握手和同步当前值

业务进程
  plx_open → 可选预分配，首次写入未命中则查找或创建并登记路由
    ├─ plx_pub → 抢占独立 owner → 写槽 → 版本和槽号共同提交 → meta 门铃
    ├─ plx_set → 等上一条释放写入资格 → 写独立槽 → 有目标时单向通知 daemon → 返回
    ├─ plx_set_wait → 等本机全部订阅回调返回及在线目标 daemon 接管
    ├─ plx_sub → 精确名称或通配模式，按目录变化增量映射
    ├─ plx_timer / plx_delay → 按单调时钟登记周期或单次任务
    ├─ plx_run → 等消息或最近的截止时间 → 串行执行回调 → plx_stop 后返回
    ├─ plx_poll → 已有主循环按需处理一批消息
    ├─ plx_snapshot → 稳定读取单个小样本、版本和年龄
    └─ plx_close → 解除映射 → 断连
```

本机与网络分别见 [v22 设计](shared-memory-design.md) 和 [网络协议](two-node.md)。

---

<details>
<summary>历史归档 · v0.3.1 / v14（旧版行为和命令）</summary>

# Plexus 当前运行时流程图

创建日期：2026-12-02
适用基线：v0.3.1（协议 v14）
说明：本文描述当前实现；v0.2.0 的目标变化在文末单列。

## 1. 总览

```text
                        控制面（只在 topic_init 使用）
  ┌──────────────┐   socket / SOCK_SEQPACKET   ┌──────────────┐
  │ 业务进程      │ ──────────────────────────> │  plexusd     │
  │ plx_topic_init│ <────────────────────────── │  分配 topic   │
  └──────┬───────┘    offset/size/capacity     └──────┬───────┘
         │                                           │
         │ mmap arena                                │ ftruncate / mmap
         ▼                                           ▼
  ┌──────────────────────────────────────────────────────────┐
  │ 全局 POSIX shm arena                                     │
  │  arena header + topic ring (ring header + slots)         │
  └──────────────────────────────────────────────────────────┘
         ▲                                           ▲
         │ 直接读写 ring                              │
         │                                           │
  ┌──────┴───────┐                            ┌──────┴───────┐
  │ 发布进程      │                            │ 订阅进程      │
  │ plx_pub      │                            │ plx_poll     │
  └──────────────┘                            └──────────────┘
```

关键点：

- socket 只用于 `plx_topic_init` 的控制请求，不承载业务 payload；
- 数据面是共享内存 ring；
- daemon 不参与发布/订阅的数据搬运和正常通知，断连时仍保留兜底唤醒；
- 一个进程只建立一条控制连接，注册任意数量 topic；
- 连接关闭时 daemon 释放该进程的全部 topic 引用，引用归零立即逻辑销毁。

## 2. 初始化路径

```text
plx_open
  └── 创建 plx_ctx_t
       └── 此时不连接 daemon

plx_topic_init(topic, max_size)
  ├── 查本地 topic 缓存
  │     └── 已存在：检查 max_size，直接返回
  ├── 未存在：
  │     ├── 若 control_fd < 0：connect(/tmp/plx-<uid>-daemon-v14.sock)
  │     ├── send(INIT_TOPIC, topic, max_size)（复用 control_fd）
  │     ├── recv(offset, region_size, capacity)
  │     ├── shm_open(global arena)
  │     ├── mmap(topic region)
  │     └── 加入本上下文 topic 缓存
  └── 返回 PLX_OK / 错误码

plx_close
  ├── 释放全部本地订阅节点
  ├── munmap 全部 topic
  ├── close(control_fd)
  │     └── daemon 感知连接关闭，释放该进程全部 topic 引用
  └── close(arena_fd)
```

## 3. 订阅路径

同一上下文可以多次调用 `plx_subscribe`；每次建立一个独立的本地订阅节点（包含 topic 指针与读游标）并返回唯一 ID。

```text
plx_subscribe(topic)
  ├── 分配一个本地订阅节点
  ├── 查找已 init 的 topic（未 init -> PLX_ERR_NOTFOUND），绑定其映射
  ├── cursor = 稳定的 active 槽版本；重试耗尽时返回 PLX_ERR_BUSY
  └── 返回唯一订阅 ID
```

协议 v12 起共享内存不再有订阅槽表，注册/退订不加锁，单 topic 订阅数没有固定上限；协议 v13 起每个 topic 固定 4 槽 SeqLock 池，最小区域 `17088 B`（页对齐 `20480 B`）。

## 4. 发布路径

```text
plx_pub(topic, data, len)
  ├── 查找 topic 映射
  ├── 读取 ctrl，CAS 抢占非 active 且 owner==0 的槽（写 slot_owner = connection_id + 1）
  ├── 设置新的奇数 seq；崩溃遗留的奇数槽保持为奇数直到写完
  ├── fetch_add(ring.pub_seq, 1) 分配版本，写 version/payload_len/payload（默认 memcpy；严格模式原子字）
  ├── 递增 seq 为偶数提交槽位，CAS 清 owner 并仅在 version > active_ver 时切换 active_idx
  ├── fetch_add(ring.publish_count, 1) 统计发布
  ├── seq_cst fetch_add(doorbell) -> 等待位图非空则 FUTEX_WAKE(INT_MAX)
  └── 返回 PLX_OK / PLX_ERR_BUSY（候选槽全忙或抢槽重试耗尽）
```

当前行为：

- 无论有没有订阅者，`plx_pub` 都写入 ring；
- 发布路径不读取订阅者游标，不因慢订阅者返回 `PLX_ERR_BUSY`；只有在没有可覆盖的槽位时才返回该错误；
- 发布路径不遍历订阅者；等待位图非空时由发布者执行 futex 唤醒；
- 每次发布至多调用一次 `FUTEX_WAKE`，但等待者多时单次调用开销仍可能增大；
- ring 槽位不足时覆盖更早的旧值（最后一个已提交样本保留），订阅者下一次 poll 只取最新值；
  没有可覆盖的槽位时返回 `PLX_ERR_BUSY`。

## 5. 轮询路径

```text
plx_poll(timeout_ms)
  └── 循环：
        ├── 从上一轮终点开始轮转遍历所有订阅：
        │     ├── plx_shm_receive(subscription)
        │     ├── 读取 ctrl、active 槽的 seq1 与 version（偶数且 version > cursor）
        │     ├── 复制 payload（默认 memcpy；严格模式原子字）；acquire fence 后复查 seq 与 ctrl
        │     ├── 回调该订阅的 callback(user_data)
        │     └── 本地 cursor = version
        ├── 处理到消息 -> 立即返回 1（不补扫、不再阻塞）
        ├── timeout_ms == 0 -> 返回 0
        ├── 收集本轮涉及的唯一 topic 等待：
        │     ├── 以 seq_cst 置本连接在每个去重 ring 的等待位
        │     ├── expected = load(ring.doorbell, seq_cst)
        │     ├── 再检查所有订阅；如快照竞争未能确认则清位重扫
        │     ├── 单 topic：futex(WAIT) 使用剩余相对超时
        │     ├── 多 topic：futex_waitv 使用绝对截止时间 + CLOCK_MONOTONIC
        │     └── 清位（所有退出路径都会清）
        └── 根据 futex 返回：
              ├── rv >= 0（被唤醒或值已变化）-> 继续循环
              ├── EAGAIN / EINTR -> 继续循环
              ├── ETIMEDOUT -> 检查总超时后继续或返回 0
              └── 其他错误 -> 返回 PLX_ERR_IO
```

默认所有本机 PUB 均直唤。显式配置 notify-coalesce N 后，某个 topic 匹配的不同连接达到 N 才合并。第一次提交以单向非阻塞控制记录通知 daemon，同一代际的后续提交只更新共享标志。daemon 先清标志再扫描订阅位图并唤醒，记录内没有消息数据。控制缓冲满时发布者立即直唤，连接断开时清标志并兜底。SET 始终独立处理。启用时需衡量控制线程调度带来的延迟。

发布者以 `seq_cst` 递增 `doorbell`，随后检查等待位图，非空时直接 `FUTEX_WAKE(INT_MAX)`。默认路径由发布者执行，daemon 不做通知扫描；断连时只遍历该连接持有的 topic；对每个 topic 依次回收写槽、清本连接等待位、推进门铃并按需兜底唤醒，最后释放引用。多 topic 订阅者用 `futex_waitv` 同时等待各 topic 的门铃，旧内核退化为首 topic 短超时等待。

## 6. 三套机制的关系

| 机制 | 作用域 | 作用 | 是否传业务数据 |
| --- | --- | --- | --- |
| 控制 socket | 进程 ↔ daemon | 注册 topic、返回区域元数据 | 否 |
| 共享内存 ring | 发布者 ↔ 订阅者 | 写 payload、读 payload | 是 |
| futex | 发布/订阅者 ↔ topic 门铃 | 订阅者等待、发布者直唤；daemon 仅在断连时兜底 | 否 |

简化为：

```text
socket  → 只做 topic 注册
ring    → 真正传数据
daemon  → 管理分配与断连回收
futex   → 等待门铃与唤醒订阅者
```

协议 v12 起数据面不再使用 `flock`：发布与订阅注册都没有需要互斥的共享状态。

## 7. 演进节点（历史摘要）

早期 v0.1.x 阶段已具备：

```text
一个进程
  ├── 一个上下文
  ├── 一条进程级控制连接
  ├── 多个订阅
  └── 最新值发布/订阅

控制 socket ：
  一次连接，注册任意数量 topic

发布：
  写入路径不扫描订阅者，不因订阅者慢而返回 busy
  只写 slot / write_pos / wake_seq / dirty

通知：
  daemon 扫描 dirty topic，按 topic 合并唤醒
  一次窗口内一个 topic 只调用一次 FUTEX_WAKE

轮询：
  只取最新可读消息
  不逐条补发，不记录 gap
```

v0.1.4 已补最小空闲区域复用；v0.1.5 完成 perf 适配；v0.1.6 增加 topic doorbell 基座和槽位写入门闩；
v0.1.7 由 daemon 接管 topic 级通知唤醒；v0.1.8 发布路径移除 flock。

</details>

## 预绑定与转发

网络工作线程在映射成功时保存指向本机 topic 的引用，直到线程关闭上下文才释放。PUB 采样和镜像写入复用同一引用，仍检查映射代际。源节点在 FILTER 登记时构建每个目标的采样位图。采样只遍历置位项，帧满时从未放入的路由继续。SET 使用反向的每个路由目标位图。订阅成员版本变化时剔除提交之后的新成员，并把该次的目标和登记版本固定到待确认项。每次重试仅枚举仍未确认的目标。
