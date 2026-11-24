# Plexus

Linux C11 本机发布/订阅中间件初版。公共 API 和 demo 保持简单，编译期宏选择后端。

- **epoll**：保留原有 AF_UNIX 本机数据面；
- **shared memory**：`plexusd` 唯一分配全局 arena，lib 在固定 topic ring 中直接收发；
- 控制 socket 只用于 `plx_topic_init`，daemon 不转发业务 payload；
- `backend_uring.c` 仅因构建兼容保留文件名，不再包含 io_uring 或 socket 数据面。

## 目录

```text
Plexus/
├── inc/plexus/           公共 API
├── src/
│   ├── lib/              公共层、epoll、共享内存后端和控制/ring 协议
│   └── daemon/           全局 arena 分配器
├── demo/
│   ├── procTX/           初始化 topic 并发布
│   └── procRX/           初始化同一 topic、订阅并校验
├── script/               双进程 + daemon 演示与扩容测试脚本
├── test/                 shared memory topic 扩容测试源码
└── doc/                  设计、API、验证记录和已知限制
```

## 公共接口

`plx_open`、`plx_close`、`plx_topic_init`、`plx_pub`、`plx_subscribe`、`plx_unsubscribe`、`plx_poll`。

shared memory 后端必须先初始化 topic：

```c
plx_topic_init(plx, "demo.basic", 64u * 1024u);
```

`max_size` 是整个 topic ring 区域的总字节上限。daemon 按页对齐，首次分配后不动态扩容；同一 topic 重复初始化必须使用相同大小。

## 构建

默认 epoll，产物路径保持不变：

```sh
make clean && make debug
```

shared memory 后端：

```sh
make clean && make debug CPPFLAGS="-DPLX_BACKEND=PLX_BACKEND_IO_URING"
```

宏 `PLX_BACKEND_IO_URING` 只是既有选择器名称，实际实现已经是共享内存。

```sh
make clean && make release
make clean
```

产物：

```text
build/lib/libplexus.so*
build/bin/plexusd
build/bin/procTX   # Debug
build/bin/procRX   # Debug
```

## 运行 demo

```sh
sh script/run_demo.sh
```

脚本先启动 `plexusd` 并等待 arena 就绪，再启动 RX 和 TX。两个 demo 都以 64 KiB 初始化 `demo.basic`；RX 先订阅，TX 随后发布五字节 `hello`。epoll 构建也可运行该脚本，只是其 topic 初始化为空操作。

手工运行 shared memory demo 时，必须先启动 `build/bin/plexusd`，再启动 RX/TX。daemon 只处理空间申请，不承载消息。

## 初版限制

- 全局 arena 上限 1 GiB；topic 数只受 arena 和系统内存约束；
- 每 topic 最多 16 个订阅者，容量由首次 `max_size` 固定；
- 未初始化 topic 的 shared memory 发布/订阅返回 `PLX_ERR_NOTFOUND`；
- 慢订阅者导致容量耗尽时返回 `PLX_ERR_AGAIN`；
- 不做单 topic 区域回收、daemon 崩溃恢复或跨节点传输；
- 回调在 `plx_poll` 调用线程同步执行，禁止回调内 close、unsubscribe 和递归 poll。

详见 [共享内存设计](doc/shared-memory-design.md)、[API 使用说明](doc/api-usage.md) 和 [已知限制](doc/known-limitations.md)。

## 验证边界

本工作区已在 16 vCPU Linux 容器（Ubuntu 6.8、GCC 15.2）完成两个后端的构建与 demo，并跑通 257/769/1025/1537 topic 扩容测试与 v3 运行时回归；验证日期 2026-11-24，命令与实际输出见 [验证记录](doc/verification.md)。该记录不写死提交哈希，避免文档与分支 HEAD 对不上，需要精确对应版本时以该文件记录的日期与环境为准。GitHub Action 继续按原触发规则分别构建两个后端，但 CI 编译通过不等于并发或异常路径验收。
