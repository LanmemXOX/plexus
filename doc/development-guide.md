# Plexus 初版本机 Demo 开发说明

## 1. 当前目标

本阶段只验证三件事：

1. `procTX`、`procRX` 能通过最小 lib 公共接口直接发布和订阅。
2. lib 能用 `epoll` 驱动本机事件，并在调用者线程中触发订阅回调。
3. topic 使用普通字符串全等匹配，payload 按原始字节交付。

接口名称和基本形式参考原方案，但当前只实现最简子集。本版本不使用共享内存，不包含业务域，不要求 daemon 注册或启动，也不提供 `plx_receive`。

## 2. 数据面与事件路径

```text
procTX ── plx_pub ── lib ── AF_UNIX datagram ── lib ── plx_poll ── procRX 回调
```

- `inc/plexus/plexus.h`：唯一公共头文件，声明六个接口、最小消息结构和固定上限。
- `src/lib/plexus.c`：发现订阅端点、直接发布、绑定订阅 socket、通过 `epoll` 等待并触发回调。
- `src/daemon/main.c`：占位程序，只维持构建产物；没有监听、注册或转发逻辑。
- `demo/procTX/main.c`：发布 `demo.basic` 的五字节 payload。
- `demo/procRX/main.c`：订阅 `demo.basic`，轮询等待并在回调中校验消息。
- `script/run_demo.sh`：启动 RX、确认订阅就绪、启动 TX、回收进程并输出日志。

`AF_UNIX SOCK_DGRAM` 是这一阶段刻意选择的临时本机传输，避免共享内存和 daemon 中转。后续正式的共享内存与 eventfd 数据面应替换 lib 内部实现，而不是改变“发布端直接到订阅端”的职责划分。

## 3. 最小发现与报文格式

订阅端按 UID 和 topic 的 FNV-1a 64 位哈希建立目录：

```text
/tmp/plx-<uid>/<topic-hash>/<pid>-<context-address>
```

每个订阅上下文在目录中绑定一个独立 `AF_UNIX` datagram 端点，并把 fd 加入自己的 `epoll`。发布端打开对应 topic 目录，向其中的端点直接发送数据报；没有目录就表示当前没有订阅者。

每个数据报只包含：

```text
uint8 topic_length
byte  topic[topic_length]   # 不带结尾 NUL
byte  payload[]             # 原始字节，可为空
```

目录名只用于发现，不能代替匹配。接收端仍从报文恢复完整 topic，并用 `strcmp` 与订阅字符串比较，因此哈希碰撞不会被当作匹配成功。目录不是 daemon 注册表，lib 不保存进程名或业务状态。

## 4. 公共接口语义

### `plx_open` / `plx_close`

`plx_open(NULL)` 创建默认上下文；当前配置结构只保留 `size` 字段，不实现域、运行模式和正式 arena 配置。失败返回 `NULL`。`plx_close(NULL)` 是空操作；正常关闭会取消仍存在的订阅、移除本机端点并释放上下文。

### `plx_subscribe`

为上下文绑定一个 topic、回调和用户指针，成功返回正数订阅 ID（当前唯一订阅固定为 1），失败返回明确的负数 `PLX_ERR_*` 错误码；上下文为空、回调为空、topic 非法或重复订阅返回 `PLX_ERR_INVAL`。当前每个上下文最多一个订阅。`bind` 和 `epoll_ctl` 在函数返回前同步完成，因此成功返回后发布端即可发现该端点。

### `plx_pub`

一步发布原始字节，不创建 loan 或消息句柄。空 payload 允许，`data == NULL` 仅在 `len == 0` 时合法。参数非法返回 `PLX_ERR_INVAL`，发送路径失败返回 `PLX_ERR_IO`；没有订阅者时仍返回 `PLX_OK`，该返回值不表示接收回调已经执行，也不提供端到端 ACK。

### `plx_poll`

- `timeout_ms > 0`：最多等待指定毫秒数。
- `timeout_ms == 0`：立即检查。
- `timeout_ms == -1`：持续等待一个事件。
- 其他负数：返回 `PLX_ERR_INVAL`。

一次调用最多处理一个事件：处理到一个事件返回 1，超时返回 0，失败返回明确的负数 `PLX_ERR_*` 错误码。匹配成功后，回调在调用 `plx_poll` 的同一线程中同步执行，lib 不创建工作线程。回调中的 topic/data 指向本次调用的临时存储，回调返回后不得继续使用。

### `plx_unsubscribe`

按订阅 ID 删除 epoll 兴趣并移除本机端点。成功返回 `PLX_OK`；上下文为空、ID 无效或当前没有订阅时返回 `PLX_ERR_NOTFOUND`；`epoll_ctl`、`unlink` 或 `close` 出现非预期错误时返回 `PLX_ERR_IO`。

## 5. 初版刻意保留的限制

- 每个上下文只有一个订阅；topic 仅支持完整字符串匹配。
- topic 最长 64 字节，payload 最长 4096 字节。
- 没有历史消息、发布确认、磁盘持久化、断线重连、背压、QoS、心跳或跨节点转发。
- 发布早于订阅时，该消息不会补投；本机 datagram 也不承诺可靠送达。
- 异常崩溃可能遗留端点文件；正常退订或关闭会清理，本版本不实现完整的生命周期回收。
- 没有共享内存生命周期、offset 布局或 ABI 冻结，因为当前完全不使用共享内存。
- 不实现 loan、批量发布、状态扫描、域、完整配置、INTERNAL 线程模式或 timer/fd 扩展接口。
- `plexusd` 仍是占位产物，不属于本 demo 的运行路径。

## 6. Demo 验收点

一次成功运行必须同时满足：

1. RX 先完成 `plx_subscribe`，脚本观察到订阅就绪后才启动 TX。
2. TX 通过 `plx_pub` 发布五字节 `hello`，不连接 daemon。
3. RX 的 `plx_poll` 返回事件，并在同一线程触发 `demo_handle_message` 回调。
4. 回调校验完整 topic、payload 长度和字节内容。
5. RX 成功退订，两个进程正常退出；脚本输出 `Plexus direct-delivery demo passed.`。

编译通过和产物存在只证明构建成功，不能替代上述运行验收。

## 7. 构建与验证

```sh
make clean
make debug
sh script/run_demo.sh
```

`make release` 只生成 lib 和 daemon 占位程序；`make clean` 删除整个 `build/`。切换模式或编译参数前必须先清理，避免复用旧对象文件。

本仓库已在 Linux 本机执行 `make clean`、`make debug` 和 `sh script/run_demo.sh`，直接发布、epoll 等待和回调闭环已通过。提交说明中加入完全独立的 `action: debug` 行后，GitHub Action 会执行严格 Debug 编译和产物检查；当前 Action 不自动运行两进程 demo。

## 8. 后续迭代顺序

1. 保持 `make debug` 与 CI 的零编译/链接警告，再运行 `script/run_demo.sh` 验证直接发布、epoll 和回调闭环。
2. 补充空 payload、错误 topic、提前发布、重复订阅和退订后不再接收等验证。
3. 单独设计并评审共享内存与 eventfd 数据面；不得在本初版中隐式宣称已经实现。
4. 在真实结构布局验证前不冻结 ABI，不提前加入完整配置、域、状态面或跨节点行为。
5. 新功能应保持职责边界：本机数据面不经过 daemon，订阅通过回调交付，事件由显式轮询或后续明确的运行模式驱动。

## 9. 编码规范与优先级

本仓库 C 代码的命名、格式、注释、变量声明、函数单一出口、返回值检查和资源清理，以 [coding-standards.md](coding-standards.md) 为准。本文只描述当前功能边界与接口语义；两者冲突时按编码规范执行，并同步修正本文和示例。
