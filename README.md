# Plexus

Linux C11 本机发布/订阅中间件，epoll 参考实现分支。公共 API 和 demo 保持简单，
数据面完全由 AF_UNIX `SOCK_DGRAM` 与本机 epoll 事件循环承担；不引入守护进程、
共享内存 arena 或 io_uring。

- **无中心进程**：发布端直接向 `/tmp/plx-<uid>/<topic-hash>/` 中发现的订阅端点发数据报；
- **每个订阅一个端点**：订阅时 `bind` 一个 `AF_UNIX` 地址，`plx_poll` 用 `epoll_wait` 收事件；
- **端点目录缓存**：按 topic 缓存端点列表，`inotify` 失效后重建，避免每次发布扫目录；
- **批量接收**：单次 `plx_poll` 内用 `recvmmsg` 连续取包，上限 `PLX_POLL_BATCH`（32）。

本分支同时携带 `perf/` 目录下的多 topic / 多进程组压测工具，作纯 epoll 基线使用。
共享内存后端及其 `plexusd` 只存在于 `main` / `share-memory` 分支，本分支不含相关代码。

## 目录

```text
Plexus/
├── inc/plexus/           公共 API（唯一对外头文件）
├── src/lib/              公共层分发与 epoll 后端实现
│   ├── plexus.c          参数校验、订阅状态、帧解析与后端分发
│   ├── backend_epoll.c   AF_UNIX socket、端点目录缓存、inotify、epoll 事件循环
│   └── internal.h        内部契约：上下文结构与后端钩子声明
├── demo/
│   ├── procTX/           初始化 topic 并发布
│   └── procRX/           初始化同一 topic、订阅并校验
├── script/               双进程演示脚本
├── perf/                 perfTX/perfRX 压测工具与拓扑脚本
└── doc/                  API、开发指南、验证记录、性能报告与已知限制
```

## 公共接口

`plx_open`、`plx_close`、`plx_topic_init`、`plx_pub`、`plx_subscribe`、`plx_unsubscribe`、`plx_poll`。

`plx_topic_init` 在本分支不分配任何资源，只保留统一的调用流程：

```c
plx_topic_init(plx, "demo.basic", 64u * 1024u);
```

`max_size` 是保留参数，必须大于 0，但当前后端忽略其数值；`epoll` 每个 topic
对应一个 `AF_UNIX` 数据报地址，不预分配区域，也不限制消息容量。每个上下文最多
一个订阅（成功时恒返回订阅 ID 1），多 topic 用「每 topic 一个 `plx_ctx_t`」实现。

## 构建

```sh
make clean && make debug      # 库 + procTX + procRX
make clean && make release    # 只出库（release 不带 demo）
make clean
```

产物：

```text
build/lib/libplexus.so*
build/bin/procTX   # Debug
build/bin/procRX   # Debug
```

需要更严格的编译口径时：

```sh
make clean && make debug CC=gcc \
    CFLAGS='-std=c11 -O0 -g3 -Wall -Wextra -Wpedantic -Werror -fPIC -pthread' \
    LDFLAGS='-Wl,--fatal-warnings'
```

## 运行 demo

```sh
sh script/run_demo.sh
```

脚本先启动 `procRX` 并等它的订阅端点就绪，再运行 `procTX` 发布五字节 `hello`，最后校验 RX 的输出并打印 `Plexus demo passed.`。无需启动任何后台进程。

手工运行：

```sh
LD_LIBRARY_PATH=build/lib ./build/bin/procRX &
LD_LIBRARY_PATH=build/lib ./build/bin/procTX
```

## 压测工具

`perf/` 是一套独立的延迟与吞吐工具，不改动库的 API 语义：

```sh
make -C perf
perf/script/run_perf.sh --topics perf.a,perf.b --rate 5000 --size 256 --duration 5
perf/script/run_topology.sh --cpus 0,1 --writers 2 --subscribers 4 --topics 1 \
    --rate 50000 --size 256 --duration 5 --repeat 3
```

参数、CSV 列定义与历史数据见 [perf/README.md](perf/README.md)。

## 初版限制

- 多端点发布是「部分成功」语义：某个端点队列满返回 `PLX_ERR_AGAIN` 时，已投递给其他端点的数据不回滚，整帧重试会产生重复投递；
- 端点缓存按 topic 分配且只增不减，进程内 topic 数量决定缓存规模；
- 死端点不会被主动清理：`ECONNREFUSED`/`ENOENT` 视为已投递，目录里的遗留条目会持续消耗每次发布的发送次数（实测 1 活 + 8 死端点使吞吐从 685,980 降到 128,350 pps）；
- 没有消息历史、ACK 或重传，`PLX_OK` 只表示本机数据报已交给内核；
- 回调在 `plx_poll` 调用线程同步执行，禁止回调内 close、unsubscribe 和递归 poll；
- 不做跨节点传输。

详见 [API 使用说明](doc/api-usage.md)、[已知限制](doc/known-limitations.md)、
[开发指南](doc/development-guide.md) 与 [验证记录](doc/verification.md)。

## 验证边界

本分支在 16 vCPU Linux 容器（Ubuntu / Linux 6.8.0-111-generic、GCC 15.2.0）上完成
`-Werror -Wl,--fatal-warnings` 构建、demo、`run_perf.sh` 与 `run_topology.sh` 冒烟，
命令与实际输出见 [验证记录](doc/verification.md)。拓扑级性能数据（epoll 单核
356 kpps、双核 691 kpps、多订阅者 9 档不可稳态）来自 `share-memory` 分支
@ 4d44060 的测量，整理见 [perf 拓扑验证报告](doc/perf-topology-report.md)。
这份报告只保留 epoll 后端结果。GitHub Action 按提交信息中的 `action: debug`
标记触发，编译、产物检查、demo 与 perf 构建都会跑，但 CI 通过不等于并发或异常路径验收。
