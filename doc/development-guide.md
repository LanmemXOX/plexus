# Plexus 初版本机 Demo 开发说明

## 1. 当前目标

本阶段只验证三件事：

1. `procTX`、`procRX` 能通过最小 lib 公共接口直接发布和订阅。
2. lib 能通过宏选择 `epoll` 或原生 `io_uring` 驱动本机事件，并在调用者线程中触发订阅回调。
3. topic 使用普通字符串全等匹配，payload 按原始字节交付。

接口名称和基本形式参考原方案，但当前只实现最简子集。本版本不使用共享内存，不包含业务域，不要求 daemon 注册或启动，也不提供 `plx_receive`。

## 2. 数据面与事件路径

```text
procTX ── plx_pub ── lib 后端 ── AF_UNIX datagram ── lib 后端 ── plx_poll ── procRX 回调
                         epoll / io_uring（宏选择）
```

- `inc/plexus/plexus.h`：唯一公共头文件，声明六个接口、最小消息结构和固定上限。
- `src/lib/plexus.c`：公共 API、端点发现、发布订阅、报文校验和同步回调。
- `src/lib/backend_config.h`：定义 `PLX_BACKEND_EPOLL` 和 `PLX_BACKEND_IO_URING`，默认选择前者。
- `src/lib/backend_epoll.c`：epoll 等待和非阻塞 `sendto` 后端。
- `src/lib/backend_uring.c`：原生 io_uring 后端；发布使用 `IORING_OP_SEND` 单次提交数据报并等待 CQE，接收使用 RECVMSG，有限等待使用 LINK_TIMEOUT。
- `src/lib/internal.h`：公共上下文和后端内部接口，不属于公共 ABI。
- `src/daemon/main.c`：占位程序，只维持构建产物；没有监听、注册或转发逻辑。
- `demo/procTX/main.c`：发布 `demo.basic` 的五字节 payload。
- `demo/procRX/main.c`：订阅 `demo.basic`，轮询等待并在回调中校验消息。
- `script/run_demo.sh`：启动 RX、确认订阅就绪、启动 TX、回收进程并输出日志。
- `perf/`：独立的延迟与吞吐对比 demo，自带 Makefile；不修改根 `Makefile` 和上述两个 demo 进程，详见 [perf/README.md](../perf/README.md)。

`AF_UNIX SOCK_DGRAM` 是这一阶段刻意选择的临时本机传输，避免共享内存和 daemon 中转。后续正式的共享内存与 eventfd 数据面应替换 lib 内部实现，而不是改变“发布端直接到订阅端”的职责划分。

## 3. 最小发现与报文格式

订阅端按 UID 和 topic 的 FNV-1a 64 位哈希建立目录：

```text
/tmp/plx-<uid>/<topic-hash>/<pid>-<sequence>
```

每个订阅上下文在目录中绑定一个独立 `AF_UNIX` datagram 端点。epoll 后端把 fd 加入事件集合；io_uring 后端在每次 `plx_poll` 中提交一次性接收请求。发布端打开对应 topic 目录，向其中的端点直接发送数据报；没有目录就表示当前没有订阅者。

为避免每次发布都 `opendir`/`readdir`，发布上下文会按 topic 目录动态缓存端点地址：初始 8 槽，全部占用时容量翻倍，不再有固定 16 槽上限。每个槽注册 inotify 监听目录的创建、删除、移动和属性变化，事件到达时使对应槽失效；监听不可用时回退到目录元数据（`st_dev`、`st_ino`、`st_size`、`st_mtim`、`st_ctim`）比较。缓存命中时发布热路径不再 `lstat`/`opendir`；重建时先登记监听再扫描，扫描后再读一次事件，避免扫描窗口内新增/删除订阅者被漏掉。运行时根目录 `/tmp/plx-<uid>` 的身份在首次校验成功后记入上下文。缓存只影响发现路径，不改变“没有订阅者仍返回 `PLX_OK`”和“topic 精确匹配”的语义。

每个数据报只包含：

```text
uint8 topic_length
byte  topic[topic_length]   # 不带结尾 NUL
byte  payload[]             # 原始字节，可为空
```

目录名只用于发现，不能代替匹配。接收端仍从报文恢复完整 topic，并与订阅字符串做长度和字节全等比较，因此哈希碰撞不会被当作匹配成功。目录不是 daemon 注册表，lib 不保存进程名或业务状态。

## 4. 公共接口语义

### `plx_open` / `plx_close`

`plx_open(NULL)` 创建默认上下文；当前配置结构只保留 `size` 字段，非 NULL 配置必须令 `size == sizeof(plx_config_t)`，不实现域、运行模式和正式 arena 配置。失败返回 `NULL`。`plx_close(NULL)` 是空操作；正常关闭会取消仍存在的订阅、移除本机端点并释放上下文。

### `plx_subscribe`

为上下文绑定一个 topic、回调和用户指针，成功返回正数订阅 ID（当前唯一订阅固定为 1），失败返回明确的负数 `PLX_ERR_*` 错误码；上下文为空、回调为空、topic 非法或重复订阅返回 `PLX_ERR_INVAL`。当前每个上下文最多一个订阅。`bind` 和后端订阅登记在函数返回前同步完成，因此成功返回后发布端即可发现该端点。

### `plx_pub`

一步发布原始字节，不创建 loan 或消息句柄。空 payload 允许，`data == NULL` 仅在 `len == 0` 时合法。参数非法返回 `PLX_ERR_INVAL`，发送路径失败返回 `PLX_ERR_IO`；至少一个订阅端点队列满返回 `PLX_ERR_AGAIN`，调用方可稍后重试，一次调用可能已成功发送到部分端点，是否整体重试由调用方决定。没有订阅者时仍返回 `PLX_OK`，该返回值不表示接收回调已经执行，也不提供端到端 ACK。发送 socket 为非阻塞；io_uring 会等待发送 CQE 并回收后才返回，因此返回后不再引用调用方的 payload 和地址存储。io_uring 的提交或等待异常会关闭 ring、取消未竟请求并失效当前后端；为防止内核异步释放引用已失效内存，失败上下文的请求存储和 ring 映射会保留到进程退出，调用方应关闭并重新打开上下文。

### `plx_poll`

- `timeout_ms > 0`：最多等待指定毫秒数。
- `timeout_ms == 0`：立即检查。
- `timeout_ms == -1`：持续等待一个事件。
- 其他负数：返回 `PLX_ERR_INVAL`。

一次调用处理一个及以上事件：就绪后会把接收队列取干（单次上限为内部批量常量，当前 32 个数据报），处理到至少一个事件返回 1，超时返回 0，失败返回明确的负数 `PLX_ERR_*` 错误码。匹配成功后，回调在调用 `plx_poll` 的同一线程中按到达顺序逐条同步执行，lib 不创建工作线程。回调中的 topic/data 指向本次调用的临时存储，回调返回后不得继续使用。

### `plx_unsubscribe`

按订阅 ID 移除后端订阅兴趣并删除本机端点。成功返回 `PLX_OK`；上下文为空、ID 无效或当前没有订阅时返回 `PLX_ERR_NOTFOUND`；后端清理或 `unlink` 出现非预期错误时返回 `PLX_ERR_IO`，但仍继续关闭 socket 并清除订阅状态。

## 5. 初版刻意保留的限制

- 每个上下文只有一个订阅；topic 仅支持完整字符串匹配。
- topic 最长 64 字节，payload 最长 4096 字节。
- 没有历史消息、发布确认、磁盘持久化、断线重连、背压、QoS、心跳或跨节点转发。
- 发布早于订阅时，该消息不会补投；本机 datagram 也不承诺可靠送达。
- 异常崩溃可能遗留端点文件；正常退订或关闭会清理，本版本不实现完整的生命周期回收。
- 没有共享内存生命周期、offset 布局或 ABI 冻结，因为当前完全不使用共享内存。
- 不实现 loan、批量发布、状态扫描、域、完整配置、INTERNAL 线程模式或 timer/fd 扩展接口。
- `plexusd` 仍是占位产物，不属于本 demo 的运行路径。
- io_uring 后端要求 Linux 内核 UAPI 和 `CONFIG_IO_URING`；SENDMSG/RECVMSG 自 5.3 起提供，LINK_TIMEOUT 自 5.5 起提供，因此本实现最低需要 5.5，建议受维护的 6.x LTS。它不依赖 liburing，不启用 SQPOLL，也不改变 AF_UNIX 的内核拷贝和目录发现路径。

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
# 默认 epoll
make clean
make debug
sh script/run_demo.sh

# A/B：改用原生 io_uring，Makefile 和产物名不变
make clean
make debug CPPFLAGS="-DPLX_BACKEND=PLX_BACKEND_IO_URING"
sh script/run_demo.sh
```

也可以编辑 `src/lib/backend_config.h` 的默认宏。两个后端源文件都由现有 `src/lib/*.c` 通配规则编译，但条件编译只让所选后端提供符号。命令行切换宏必须先 `make clean`；直接编辑头文件会由现有 `-MMD -MP` 依赖触发重编译。

`make release` 只生成 lib 和 daemon 占位程序；`make clean` 删除整个 `build/`。切换模式或编译参数前必须先清理，避免复用旧对象文件。所有产物路径保持不变，后端切换直接覆盖同名库和可执行文件。

两个后端都已在 Linux 本机完成直接发布、等待和回调闭环验证（`sh script/run_demo.sh` 均通过），并各自完成 1k 到 1M pps 的延迟与吞吐压测。提交说明中加入完全独立的 `action: debug` 行后，GitHub Action 会依次严格编译两个后端并检查同名产物；当前 Action 不自动运行两进程 demo，编译通过不能替代实机运行验收。

### 性能对比 demo

`perf/` 是独立的收发压测工具，构建与根工程隔离，产物在 `perf/build/`：

```sh
make -C perf
sh perf/script/run_perf.sh --rate 200000 --size 32 --duration 5
```

默认 epoll 后端；要测 io_uring，先清理再传入宏：

```sh
make -C perf clean
make -C perf CPPFLAGS="-DPLX_BACKEND=PLX_BACKEND_IO_URING"
sh perf/script/run_perf.sh --no-build --rate 200000 --size 32 --duration 5
```

`run_perf.sh` 先启动 RX 并等待订阅就绪，再启动 TX；成功时打印两端 pps、吞吐、延迟分位和序列统计对比表并删除日志，失败时保留日志并返回非零。参数含义和报文格式见 [perf/README.md](../perf/README.md)。

单进程可同时收发多个 topic（`--topics a,b,c`），每个 topic 使用独立的 `plx_ctx_t`，因为当前库的一个上下文只支持一个订阅；脚本还支持多组并发进程（`--groups N --topics-per-group M`）。

```sh
sh perf/script/run_perf.sh --topics perf.a,perf.b,perf.c --rate 20000 --duration 3
sh perf/script/run_perf.sh --groups 3 --topics-per-group 2 --rate 20000 --duration 3
```

`perfTX` 的 `--spin-us` 控制每次等待末尾的自旋窗口，默认按运行期睡眠过冲标定；单 topic、1 kpps、256 B 时，p50 从约 125 µs 降到约 37 µs。残留的偶发 `max_latency_us` 尖峰（数毫秒）来自宿主机对 vCPU 的抢占，容器内不可消除，评估时应以 p99/p999 为准。大批量并发时默认的自动标定值反而最差（16 topic 的包间隔只有 62.5 µs，自旋窗口远大于包间隔），应显式给 `--spin-us 0` 或 `200`。

前期 32 组 × 16 topic 在 `--spin-us 0` 下失败（发送端被拖到 20 s 以上）的问题已定位并修复：根因不在事件循环、也不在通信接口，而是 `perf_wait_until_ns` 把「目标时刻已过」的判断放在休眠分支之后，导致每个落后于计划的数据包仍要付一次约 490 µs 的 `clock_nanosleep` 唤醒成本。修复后该场景 p50 约 1 ms、p99 6–7 ms，复用 `--spin-us 0` 即可通过。通信接口层另有队列深度约束：AF_UNIX 接收队列深度受 `net.unix.max_dgram_qlen` 限制（本容器 10）；发送 socket 已改为非阻塞，订阅方停止取包时发布返回 `PLX_ERR_AGAIN`，不再阻塞调用线程。

并发规模的上限是 `--topics-per-group 1..256`、`--groups 1..32`；16 组 × 256 topic 时每个进程要开 256 个 socket，需要先 `ulimit -n 65536`（默认软限 1024 不够）。16 vCPU 容器上实测：进程数超过核数后，多 topic 场景（每个 RX 无阻塞轮询占满一核）会整体退化为亚毫秒到毫秒级 p50，而单 topic 场景因使用短阻塞仍保持几十微秒；完整矩阵与拐点分析见 [perf/README.md](../perf/README.md) 的「并发规模压测」一节。

吞吐方面，单进程 topic 数越多越慢：16 topic 约 52 万 pps、64 topic 约 50 万、256 topic 约 42 万；要靠增加进程组堆总吞吐，16 vCPU 上聚合约 1.5–1.6 M pps 饱和（32~64 个进程、CPU 96–99%）。优化前的 16 组 × 256 topic 实测约 **1.2 M pps / p50 1.2 ms / p99 6.5 ms**，报文 4096 B 时约 96 万 pps、31.5 Gbps。完成动态缓存、inotify 与批量接收优化后复测：单上下文 256 topic 从约 20.4 万提升到约 43.9 万 pps（约 2.1×）；但 16 组 × 256 topic 仍约 **113 万 pps**（32 个进程已抢满 16 vCPU，与优化前基本持平），4096 B 约 **92.8 万 pps / 30.4 Gbps**。32 组 × 256 topic 反而降到 97 万 pps 并大量越过直方图上限，属过载。io_uring 批量接收在 1 组 × 256 topic 下 p50 约 1207 µs，明显高于 epoll `recvmmsg` 的 36 µs。

## 8. 后续迭代顺序

1. 保持两个后端的 `make debug` 与 CI 零编译/链接警告，再分别运行 `script/run_demo.sh`，验证非阻塞发布、`PLX_ERR_AGAIN` 背压、有限超时、持续等待和回调闭环。
2. 补充空 payload、错误 topic、提前发布、重复订阅和退订后不再接收等验证。
3. 单独设计并评审共享内存与 eventfd 数据面；不得在本初版中隐式宣称已经实现。
4. 在真实结构布局验证前不冻结 ABI，不提前加入完整配置、域、状态面或跨节点行为。
5. 新功能应保持职责边界：本机数据面不经过 daemon，订阅通过回调交付，事件由显式轮询或后续明确的运行模式驱动。

## 9. 编码规范与优先级

本仓库 C 代码的命名、格式、注释、变量声明、函数单一出口、返回值检查和资源清理，以 [coding-standards.md](coding-standards.md) 为准。本文只描述当前功能边界与接口语义；两者冲突时按编码规范执行，并同步修正本文和示例。
