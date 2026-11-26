# Plexus epoll 分支开发指南

## 1. 当前目标

本分支是 `epoll` 参考基线：只保留 AF_UNIX 数据报 + epoll 一个后端，
外加 `perf/` 压测工具。目的是给后续实现（包括共享内存版本）提供一个
可独立构建、可复现、行为稳定的对照物。

- 公共 API 对 demo 与 perf 保持统一，不引入 loan、通配符、QoS 或跨节点协议；
- `plx_topic_init` 在 epoll 后端不分配资源，仅做参数校验，保证调用方无需条件编译；
- 不引入 daemon、共享内存、io_uring 或任何后台常驻进程。

## 2. 分层

### `src/lib/plexus.c`

只做公共参数校验、订阅状态和七个 API 的后端分发。不包含 socket、目录缓存或
任何传输细节。FNV-1a 哈希（`plx_internal_topic_hash`）与 topic 合法性校验
（`plx_internal_valid_topic`）也在这里，供后端复用。

### `src/lib/backend_epoll.c`

拥有 AF_UNIX socket、`/tmp/plx-<uid>/<topic-hash>/` 目录发现、动态缓存槽、
inotify 失效通知和 epoll 批量接收逻辑。

- `plx_backend_init` 创建订阅端点 socket 与 `epoll` 实例；
- `plx_backend_topic_init` 是空操作，只校验 `max_size > 0`；
- `plx_backend_pub` 逐端点非阻塞 `sendto`；
- `plx_backend_poll` 用 `recvmmsg` 批量收取数据报并逐帧回调；
- 端点集合按 topic 目录缓存，`inotify` 可用时靠事件失效，不可用时退化为
  `stat` 元数据比较。

### `inc/plexus/plexus.h`

唯一的公开头文件。除它之外的后端结构（`plx_epoll_state_t`、
`plx_cache_slot_s`、`plx_endpoint_list_s` 等）都是非公开实现，可随时调整。

### `src/lib/internal.h`

后端与公共层之间的契约：`struct plx_ctx_s`、帧尺寸、批量上限和
`plx_backend_*` 钩子声明。不对外安装。

### `perf/`

独立于库的压测工具，用公共 API 压测，不修改库语义。多 topic 通过
"每 topic 一个 `plx_ctx_t`" 实现。

## 3. 必守约束

1. 公共层（`plexus.c`）不得直接接触 socket、文件系统或 epoll；
2. `inc/plexus/plexus.h` 之外的后端结构必须保持非公开；
3. 发布热路径不得新增 `open`/`stat`；目录变化只能通过缓存与 inotify 感知；
4. `plx_pub` 的 `PLX_ERR_AGAIN` 是背压信号，不得当成致命错误；
5. 回调内不得 close/unsubscribe/递归 poll，实现侧也不提供重入保护；
6. 新增文件必须进 `git`，构建产物（`build/`、`perf/build/`）不得提交；
7. 遵守 `doc/coding-standards.md`：goto 单出口、`(void)` 处理未用返回值、
   中文注释保持现状风格。

## 4. 构建

```sh
make clean && make debug
```

产物：`build/lib/libplexus.so*`、`build/bin/procTX`、`build/bin/procRX`。
`make release` 只构建库，不含 demo。

带警告即错误的构建：

```sh
make clean && make debug CC=gcc \
  CFLAGS='-O0 -g3 -Wall -Wextra -Wpedantic -Werror -fPIC -pthread'
```

perf 工具单独构建：

```sh
make -C perf clean && make -C perf
```

`perf/Makefile` 用 `$(wildcard ../src/lib/*.c)` 收集库源码，新增后端文件会被自动纳入，
但本分支只有 `plexus.c` 与 `backend_epoll.c`。

## 5. 基本功能验证

```sh
sh script/run_demo.sh
```

脚本顺序：

1. 检查 `build/bin/procRX`、`build/bin/procTX` 存在；
2. 启动 RX，等待日志出现 `subscribed to`；
3. 运行 TX 发布 `hello`；
4. RX 在 `plx_poll` 回调校验 topic、长度和内容；
5. 取 RX 退出码，打印两段日志和 `Plexus demo passed.`。

压测冒烟：

```sh
sh perf/script/run_perf.sh --no-build --topics-per-group 2 \
  --rate 20000 --size 256 --duration 1 --repeat 1 --warmup-ms 100
sh perf/script/run_topology.sh --no-build --cpus 0 --writers 1 \
  --subscribers 1 --topics 1 --rate 5000 --size 256 --duration 1 \
  --repeat 1 --warmup-ms 100
```

建议后续在 Linux 增加：

- 多进程长时间并发与 `SIGKILL` 后的端点清理；
- `inotify` 溢出与目录高速增删的竞态；
- 多发布者、多订阅者、慢订阅者的边界；
- 静态/动态内存检查和故障注入。

## 6. 调试边界

发布侧问题检查：

- `/tmp/plx-<uid>/<topic-hash>/` 是否存在，目录里的 socket 是否对应活进程；
- 缓存端点列表是否包含已死端点（`sendto` 返回 `ECONNREFUSED` 会被当成功）；
- `plx_pub` 返回 `PLX_ERR_AGAIN` 时，是哪个端点的接收队列满了。

接收侧问题检查：

- 订阅 socket 是否已 `bind` 并加入 `epoll`；
- `recvmmsg` 的 `MSG_TRUNC` 是否触发（payload 超过 `PLX_MAX_PAYLOAD`）；
- 帧长度字段与 topic 字段是否与发送端一致；
- 回调内是否发生了 close/unsubscribe 等禁止操作。

## 7. 后续工作

先把并发与异常路径的回归补齐，再评估端点探活（`connect` 探测或 `kill(pid, 0)`）、
缓存槽回收，以及批量发送（`sendmmsg`）。不要在本分支引入 daemon 或共享内存，
保持它作为纯 epoll 对照物的可读性。

当前已知限制见 [known-limitations.md](known-limitations.md)，
接口用法见 [api-usage.md](api-usage.md)，性能数据见
[perf-topology-report.md](perf-topology-report.md)。
