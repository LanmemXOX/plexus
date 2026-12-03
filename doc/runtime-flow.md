# Plexus 当前运行时流程图

创建日期：2026-12-02
适用基线：v0.1.6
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
  │  arena header + topic ring + subscriber slots + payload  │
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
- daemon 不参与发布/订阅的数据搬运；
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
  │     ├── 若 control_fd < 0：connect(/tmp/plx-<uid>-daemon-v6.sock)
  │     ├── send(INIT_TOPIC, topic, max_size)（复用 control_fd）
  │     ├── recv(offset, region_size, capacity)
  │     ├── shm_open(global arena)
  │     ├── mmap(topic region)
  │     └── 加入本上下文 topic 缓存
  └── 返回 PLX_OK / 错误码

plx_close
  ├── 退订全部订阅
  ├── munmap 全部 topic
  ├── close(control_fd)
  │     └── daemon 感知连接关闭，释放该进程全部 topic 引用
  └── close(arena_fd)
```

## 3. 订阅路径

同一上下文可以多次调用 `plx_subscribe`；每次注册一个独立订阅槽并返回唯一 ID。

```text
plx_subscribe(topic)
  ├── 查找已 init 的 topic
  ├── flock(arena_fd, LOCK_EX)
  ├── 扫描 ring 的 16 个 subscriber slot
  │     ├── 找 FREE
  │     ├── CAS FREE -> REGISTERING
  │     ├── read_pos = write_pos
  │     ├── owner_token = pid + state
  │     └── state = ACTIVE
  ├── active_subscribers++
  ├── flock(arena_fd, LOCK_UN)
  └── 返回唯一订阅 ID（v0.1.1 起为正数，不再恒为 1）
```

## 4. 发布路径

```text
plx_pub(topic, data, len)
  ├── 查找 topic 映射
  ├── plx_shm_reserve()
  │     └── 原子推进 write_pos，不扫描订阅者
  ├── 按 position % capacity 定位 slot
  ├── slot.sequence = WRITING | (position + 1)
  ├── memcpy(payload -> slot)
  ├── payload_len = len
  ├── release store(slot.sequence = position + 1)
  ├── fetch_add(ring.wake_seq, 1)   # topic 级门铃
  ├── store(ring.dirty = 1)
  └── 返回 PLX_OK / 错误码
```

当前行为：

- 无论有没有订阅者，`plx_pub` 都写入 ring；
- 发布路径不读取订阅者游标，不因慢订阅者返回 `PLX_ERR_BUSY`；
- 发布路径不遍历订阅者，也不执行 futex 唤醒；
- 订阅者数量不影响发布路径的系统调用次数；
- ring 槽位不足时覆盖旧值，订阅者下一次 poll 只取最新值。

## 5. 轮询路径

```text
plx_poll(timeout_ms)
  └── 循环：
        ├── 遍历所有订阅：
        │     ├── plx_shm_receive(subscription)
        │     ├── 读 write_pos；若 read_pos < write_pos
        │     ├── 取 write_pos - 1 对应的最新 slot
        │     ├── 校验 slot.sequence == write_pos
        │     ├── 复制 payload 到本地并二次校验 slot.sequence
        │     ├── 回调该订阅的 callback(user_data)
        │     └── read_pos = write_pos
        ├── 处理到消息 -> 返回 1
        ├── timeout_ms == 0 -> 返回 0
        ├── 选择一个订阅等待 topic 门铃：
        │     ├── waiter_count++
        │     ├── expected = ring.wake_seq
        │     ├── 再检查所有订阅
        │     ├── 单订阅：futex(WAIT, &ring.wake_seq) 使用完整剩余超时
        │     ├── 多订阅：futex(WAIT) 使用 10ms 短超时后重新扫描
        │     └── waiter_count--
        └── 根据 futex 返回：
              ├── 0 / EAGAIN / EINTR -> 继续循环
              ├── ETIMEDOUT -> 检查总超时后继续或返回 0
              └── 其他错误 -> 返回 PLX_ERR_IO
```

daemon 按 adaptive / immediate / spin / timed 模式扫描 dirty topic；同一 topic
在一个窗口内只执行一次 `FUTEX_WAKE(INT_MAX)`。多 topic 订阅者使用
`futex_waitv` 同时等待所有 topic 门铃，旧内核退化为首 topic 短超时等待。

## 6. 三套机制的关系

| 机制 | 作用域 | 作用 | 是否传业务数据 |
| --- | --- | --- | --- |
| 控制 socket | 进程 ↔ daemon | 注册 topic、返回区域元数据 | 否 |
| 共享内存 ring | 发布者 ↔ 订阅者 | 写 payload、读 payload | 是 |
| futex | 订阅者 ↔ topic 门铃 | 订阅者睡眠、daemon 唤醒 | 否 |
| daemon notifier | dirty topic ↔ 订阅者 | 扫描 dirty、合并唤醒 | 否 |
| flock | arena | 串行化订阅槽注册/退订 | 否 |

简化为：

```text
socket  → 只做 topic 注册
ring    → 真正传数据
daemon  → 只发现 dirty 并合并唤醒
futex   → 只负责“叫醒订阅者”
flock   → 只负责订阅槽注册/退订互斥
```

## 7. 后续变化

当前 v0.1.3 已具备：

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
