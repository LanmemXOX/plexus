# Plexus

Linux C11 本机发布/订阅中间件初版。公共 API 与 demo 保持简单，数据面只有一条实现：
由 `plexusd` 统一分配全局 arena，lib 在固定 topic ring 中直接收发。

- **共享内存数据面**：`plexusd` 是本机唯一分配者，lib 通过映射后的固定 ring 直接读写；
- 控制 socket 只服务于 `plx_topic_init`，daemon 从不接触业务 payload；
- 同一 topic 的多个订阅者共享一份 ring，各自维护读游标，不做按订阅者复制；
- 后端实现位于 `src/lib/backend_shm.c`，文件名与实现一致，不再保留历史名称。

## 目录

```text
Plexus/
├── inc/plexus/           公共 API
├── src/
│   ├── lib/              公共层、共享内存后端与控制/ring 协议
│   └── daemon/           全局 arena 分配器
├── demo/
│   ├── procTX/           初始化 topic 并发布
│   └── procRX/           初始化同一 topic、订阅并校验
├── script/               双进程 + daemon 演示与 topic 扩容测试脚本
├── test/                 共享内存 topic 扩容测试源码
├── perf/                 多 topic / 多进程组压测工具
└── doc/                  设计、API、验证记录和已知限制
```

## 公共接口

`plx_open`、`plx_close`、`plx_topic_init`、`plx_pub`、`plx_subscribe`、`plx_unsubscribe`、`plx_poll`。

发布与订阅前必须先初始化 topic：

```c
plx_topic_init(plx, "demo.basic", 64u * 1024u);
```

`max_size` 是整个 topic ring 区域的总字节上限，不是 payload 大小。daemon 按页对齐，
首次分配后不动态扩容；同一 topic 重复初始化必须使用相同大小。

## 构建

```sh
make clean && make debug
```

产物：

```text
build/lib/libplexus.so*
build/bin/plexusd
build/bin/procTX   # Debug
build/bin/procRX   # Debug
```

release 只构建库与 daemon：

```sh
make clean && make release
```

更严格的本地检查：

```sh
make clean && make debug CC=gcc \
  CFLAGS='-std=c11 -O0 -g3 -Wall -Wextra -Wpedantic -Werror -fPIC -pthread' \
  LDFLAGS='-Wl,--fatal-warnings'
```

清理：`make clean`。

## 运行 demo

```sh
sh script/run_demo.sh
```

脚本先启动 `plexusd` 并等待 arena 就绪，再启动 RX 和 TX。两个 demo 都以 64 KiB
初始化 `demo.basic`；RX 先订阅，TX 随后发布五字节 `hello`。

手工运行时必须先启动 `build/bin/plexusd`：

```sh
LD_LIBRARY_PATH=build/lib ./build/bin/procRX &
LD_LIBRARY_PATH=build/lib ./build/bin/procTX
```

## 压测工具

```sh
make -C perf
perf/script/run_perf.sh --topics a,b --rate 20000 --size 256 --duration 5
perf/script/run_topology.sh --cpus 0,1 --writers 1 --subscribers 2 --rate 50000
```

脚本会自动启动并清理 `plexusd`。参数、CSV 列与测量口径见 [perf/README.md](perf/README.md)。

## 初版限制

- 全局 arena 上限 1 GiB；topic 数只受 arena 与系统内存约束；
- 每 topic 最多 16 个订阅者，容量由首次 `max_size` 固定；
- 未初始化 topic 的发布/订阅返回 `PLX_ERR_NOTFOUND`；
- 慢订阅者导致 ring 满时返回 `PLX_ERR_AGAIN`；
- 不做单 topic 区域回收、daemon 崩溃恢复或跨节点传输；
- 回调在 `plx_poll` 调用线程同步执行，禁止回调内 close、unsubscribe 和递归 poll。

详见 [共享内存设计](doc/shared-memory-design.md)、[API 使用说明](doc/api-usage.md) 和 [已知限制](doc/known-limitations.md)。

## 验证边界

本工作区已在 16 vCPU Linux 容器（Ubuntu 6.8、GCC 15.2）完成构建、demo、257/769/1025/1537
topic 扩容测试与 perf 冒烟；验证日期 2026-11-26，命令与实际输出见 [验证记录](doc/verification.md)。
该记录不写死提交哈希，需要精确对应版本时以文件内记录的日期与环境为准。

GitHub Action 只在 commit message 第二行起出现独立行 `action: debug`（或手动触发）时构建
并运行 demo，编译通过不等于并发或异常路径验收。
