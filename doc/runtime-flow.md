# Plexus 当前运行时流程图

创建日期：2026-12-02
适用基线：v0.1.1
说明：本文描述当前实现；v0.1.5 的目标变化在文末单列。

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
- 当前每个 topic 初始化都会建立一次控制 socket 连接；
- v0.1.1 / v0.1.2 继续保持每 topic 一次连接，v0.1.3 随 topic 引用计数一起改为进程级长连接。

## 2. 初始化路径

```text
plx_open
  └── 创建 plx_ctx_t
       └── 此时不连接 daemon

plx_topic_init(topic, max_size)
  ├── 查本地 topic 缓存
  │     └── 已存在：检查 max_size，直接返回
  ├── 未存在：
  │     ├── socket(AF_UNIX, SOCK_SEQPACKET)
  │     ├── connect(/tmp/plx-<uid>-daemon-v3.sock)
  │     ├── send(INIT_TOPIC, topic, max_size)
  │     ├── recv(offset, region_size, capacity)
  │     ├── close(socket)
  │     ├── shm_open(global arena)
  │     ├── mmap(topic region)
  │     └── 加入本上下文 topic 缓存
  └── 返回 PLX_OK / 错误码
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
  │     ├── waiting = 0
  │     ├── wake_sequence = 0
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
  ├── flock(arena_fd, LOCK_SH)
  ├── plx_shm_reserve()
  │     ├── 扫描所有 ACTIVE subscriber
  │     │     ├── active == 0 -> 返回 NOTFOUND
  │     │     ├── 计算 slowest read_pos
  │     │     └── ring 满 -> 返回 PLX_ERR_AGAIN
  │     └── CAS write_pos++
  ├── memcpy(payload -> slot)
  ├── payload_len = len
  ├── release store(slot.sequence = position + 1)
  ├── 对每个 ACTIVE subscriber：
  │     └── 如果 waiting != 0：
  │           ├── wake_sequence++
  │           └── futex(WAKE, &wake_sequence)
  ├── flock(arena_fd, LOCK_UN)
  └── 返回 PLX_OK / PLX_ERR_AGAIN / 错误码
```

当前行为：

- 没有订阅者时：`plx_shm_reserve` 返回 `PLX_ERR_NOTFOUND`，`plx_pub` 转成
  `PLX_OK`，但**不写 payload**；
- 有慢订阅者时：ring 满返回 `PLX_ERR_AGAIN`；
- 订阅者数量会影响发布容量判断；
- 订阅者数量也会影响唤醒成本。

## 5. 轮询路径

```text
plx_poll(timeout_ms)
  └── 循环：
        ├── 遍历所有订阅：
        │     ├── plx_shm_receive(subscription)
        │     ├── 读该订阅 read_pos 对应 slot
        │     ├── 校验 slot.sequence == read_pos + 1
        │     ├── 回调该订阅的 callback(user_data)
        │     └── read_pos++
        ├── 处理到消息 -> 返回 1
        ├── timeout_ms == 0 -> 返回 0
        ├── 选择一个订阅等待：
        │     ├── waiting = 1
        │     ├── expected = wake_sequence
        │     ├── 再检查所有订阅
        │     ├── 单订阅：futex(WAIT) 使用完整剩余超时
        │     ├── 多订阅：futex(WAIT) 使用 10ms 短超时后重新扫描
        │     └── waiting = 0
        └── 根据 futex 返回：
              ├── 0 / EAGAIN / EINTR -> 继续循环
              ├── ETIMEDOUT -> 检查总超时后继续或返回 0
              └── 其他错误 -> 返回 PLX_ERR_IO
```

多订阅当前使用短超时轮询等待，保证任意订阅到达后最迟约 10ms 被重新扫描；
后续可改为 eventfd / epoll 或 futex_waitv。

## 6. 三套机制的关系

| 机制 | 作用域 | 作用 | 是否传业务数据 |
| --- | --- | --- | --- |
| 控制 socket | 进程 ↔ daemon | 注册 topic、返回区域元数据 | 否 |
| 共享内存 ring | 发布者 ↔ 订阅者 | 写 payload、读 payload | 是 |
| futex | 订阅者槽 ↔ 发布者 | 订阅者睡眠、发布者唤醒 | 否 |
| flock | arena | 保护订阅注册与发布之间的竞态 | 否 |

简化为：

```text
socket  → 只做 topic 注册
ring    → 真正传数据
futex   → 只负责“叫醒订阅者”
flock   → 只负责共享元数据互斥
```

## 7. v0.1.5 的目标变化

当前 v0.1.1 模型是“每 topic 一次 socket + 背压发布 + 单上下文多订阅”。

v0.1.3 起先把控制 socket 改为进程级长连接；v0.1.5 继续完成最新值发布/订阅：

```text
一个进程
  ├── 一个上下文
  ├── 一条进程级控制连接
  ├── 多个订阅
  └── 最新值发布/订阅

控制 socket ：
  v0.1.3 起一次连接，注册任意数量 topic

发布：
  写入路径不扫描订阅者，不因订阅者慢而返回 busy
  订阅者只影响 futex 唤醒

轮询：
  只取最新可读消息
  不逐条补发，不记录 gap
```
