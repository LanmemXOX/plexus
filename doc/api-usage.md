# Plexus API 使用说明

## 1. 当前接口

```c
plx_ctx_t *plx_open(const plx_config_t *cfg);
void plx_close(plx_ctx_t *plx);
int plx_topic_init(plx_ctx_t *plx, const char *topic, size_t max_size);
int plx_pub(plx_ctx_t *plx, const char *topic, const void *data, size_t len);
plx_sub_id_t plx_subscribe(plx_ctx_t *plx, const char *pattern,
                           plx_cb_t cb, void *ud);
int plx_unsubscribe(plx_ctx_t *plx, plx_sub_id_t id);
int plx_poll(plx_ctx_t *plx, int timeout_ms);
```

约束：

- topic 非空，长度不超过 `PLX_MAX_TOPIC = 64`；
- payload 不超过 `PLX_MAX_PAYLOAD = 4096`；
- 每个上下文最多一个订阅；
- topic 只做完整字符串全等匹配；
- 回调及 `plx_msg_t` 中指针仅在本次同步回调期间有效；
- 回调内禁止 close、unsubscribe 和递归 poll。

## 2. 后端差异

| 接口 | epoll | shared memory |
|---|---|---|
| `plx_topic_init` | 空操作，保留统一调用流程 | 向 daemon 申请并映射固定区域 |
| `plx_pub` | 原有 AF_UNIX 数据面 | 直接写 daemon 分配的共享 ring |
| `plx_subscribe` | 创建本机 socket 端点并加入 epoll | 在已初始化 ring 注册固定订阅槽 |
| `plx_poll` | epoll + 批量接收 | 用户态 ring 检查 + futex 等待 |
| `plx_close` | 关闭端点和缓存 | 释放本地映射，不解除全局 arena |

shared memory 后端发布或订阅前，必须对同一 topic 成功执行 `plx_topic_init`，否则返回 `PLX_ERR_NOTFOUND`。

## 3. 生命周期

```text
plx_open
  -> plx_topic_init（每个待使用 topic 一次）
  -> plx_subscribe（RX）或 plx_pub（TX）
  -> plx_poll（RX）
  -> plx_unsubscribe
  -> plx_close
```

shared memory 进程还需先运行 `plexusd`。`plx_open` 本身不连接 daemon，首次 `plx_topic_init` 才发起控制请求。

## 4. plx_topic_init

```c
int result = plx_topic_init(plx, "demo.basic", 64u * 1024u);
```

`max_size` 包含 ring header、订阅槽和消息槽的总字节数。daemon 按页向上取整并返回固定偏移、区域大小和容量。

规则：

- 第一次申请决定区域，之后不动态扩容；
- 同一上下文重复初始化同一 topic，大小必须一致；
- 不同进程重复初始化由 daemon 幂等返回原区域，原始大小不同返回 `PLX_ERR_INVAL`；
- 区域不足以容纳最小 ring 返回 `PLX_ERR_INVAL`；
- 全局 arena 或 topic 记录耗尽返回 `PLX_ERR_NOMEM`；
- daemon 不存在、协议失败或映射失败返回 `PLX_ERR_IO` / `PLX_ERR_PROTO`。

epoll 后端不分配共享内存，但 demo 仍调用此接口以保持同一代码流程。

## 5. plx_pub

```c
static const uint8_t payload[] = {'h', 'e', 'l', 'l', 'o'};
int result = plx_pub(plx, "demo.basic", payload, sizeof(payload));
```

shared memory 路径：

1. 查找当前上下文已初始化的 topic 映射；
2. 在固定容量内 CAS 预留槽位；
3. 只写 payload 和 payload 长度，topic 由固定 ring 标识；
4. release 提交 sequence；
5. 仅对已设置等待状态的活跃订阅者执行 futex 唤醒。

没有订阅者返回 `PLX_OK`，不写槽。最慢订阅者落后达到 ring 容量时返回 `PLX_ERR_AGAIN`。部分提交后唤醒失败可能返回 `PLX_ERR_IO`，重试是否会产生重复消息由业务决定。

## 6. plx_subscribe

```c
plx_sub_id_t id = plx_subscribe(plx, "demo.basic", callback, user_data);
```

shared memory 后端要求 topic 已初始化。新订阅从当前写位置开始，不读取历史消息。每个 ring 有 16 个固定订阅槽，槽满返回 `PLX_ERR_AGAIN`。

注册状态为 `FREE -> REGISTERING -> ACTIVE`，发布共享锁与注册独占锁共同避免初始游标竞态。

## 7. plx_poll

```c
int result = plx_poll(plx, 3000);
```

- 返回 1：处理至少一个事件；
- 返回 0：超时或本次非阻塞检查无事件；
- 返回负数：参数、协议或系统错误；
- `timeout_ms > 0`：有限等待；
- `timeout_ms == 0`：立即检查；
- `timeout_ms == -1`：持续等待。

shared memory 快路径只读 ring，回调直接引用共享 payload，topic 来自当前订阅上下文。空 ring 先设置等待状态并再次检查 ring，再使用进程间共享 futex；发布端只对等待中的订阅者递增 `wake_sequence` 并唤醒。单次调用最多处理内部批量常量 32 条，回调在调用线程逐条执行。

同一上下文的 `plx_poll` 不得与其他线程的 `plx_unsubscribe` 或 `plx_close` 并发。回调内禁止 `plx_poll`、`plx_unsubscribe` 和 `plx_close`。

## 8. plx_unsubscribe 与 plx_close

退订释放固定订阅槽，但 topic 映射仍保留给后续发布或重新订阅。客户端不回收 topic 区域，也不 `shm_unlink` 全局 arena。

退订只有在后端清理成功后才清除公共订阅状态。若取得独占锁或其他清理步骤失败，可使用相同上下文和订阅 ID 重试；在退订成功前不能覆盖式重新订阅。

`plx_close` 会尽力退订，然后释放所有 topic 映射和 arena fd。由于 `close` 没有返回值，持续系统调用失败时无法向调用者报告残留状态；daemon 统一拥有全局区域，正常退出时解除 arena 名称。

## 9. demo

`procTX` 与 `procRX` 都执行：

```c
plx_topic_init(plx, "demo.basic", 64u * 1024u);
```

运行：

```sh
make clean && make debug CPPFLAGS="-DPLX_BACKEND=PLX_BACKEND_IO_URING"
sh script/run_demo.sh
```

脚本启动 daemon、RX、TX，并校验完整 topic、五字节长度和 `hello` 内容。业务数据始终只在 daemon 分配的共享区域中传递。
