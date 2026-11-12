# Plexus

Plexus 是一个 Linux C11 通信中间件项目。当前仓库实现的是**最简本机直接发布/订阅 demo**：`procTX` 和 `procRX` 只调用 `libplexus.so`，由订阅回调完成原始字节通信。

本版本不使用共享内存，不包含业务域行为，不要求启动 `plexusd`，也没有 daemon 注册或数据中转。

## 初版范围

- `procTX` 是发布端，`procRX` 是订阅端，二者通过 lib 直接通信。
- lib 提供 `epoll`（默认）和原生 Linux `io_uring` 两种可选后端，都在调用 `plx_poll` 的线程中同步执行订阅回调。
- 本机临时传输使用 `AF_UNIX SOCK_DGRAM`：订阅者创建端点，发布者直接发送到匹配的端点，不经过 daemon。发布端按 topic 目录动态缓存已发现的端点，并用 inotify 监听目录变化；缓存命中时热路径不查目录，订阅增删会触发重建。
- topic 只做普通字符串完全相等匹配，不支持通配符、前缀或正则。
- 数据按原始字节发送；topic 最长 64 字节，payload 最长 4096 字节。
- 暂不实现共享内存、跨节点、业务域、QoS、持久化、消息借用和正式状态面。

## 目录

```text
Plexus/
├── doc/
│   ├── api-usage.md          公共 API 用法与最小示例
│   ├── coding-standards.md   编码规范
│   ├── development-guide.md  当前实现边界与开发说明
│   └── known-limitations.md  当前版本已知限制
├── inc/plexus/plexus.h       最小公共 C API
├── src/
│   ├── lib/plexus.c         公共 API、端点发现、发布订阅与报文校验
│   ├── lib/backend_config.h 后端选择宏，默认 epoll
│   ├── lib/backend_epoll.c  epoll 后端
│   ├── lib/backend_uring.c  原生 io_uring 后端，无 liburing 依赖
│   ├── lib/internal.h       公共层与后端的内部契约
│   └── daemon/main.c        仅保留构建目标的占位程序，demo 不使用
├── demo/
│   ├── procTX/main.c        发布端，调用 open/pub/close
│   └── procRX/main.c        订阅端，调用 open/subscribe/poll/unsubscribe/close
├── script/run_demo.sh       两进程 demo 入口
├── Makefile                 唯一构建入口
└── .github/workflows/       Debug 编译检查
```

## 公共接口

接口形式参考原方案，但这里只实现最简子集，不宣称完整实现或冻结正式 ABI：

```c
plx_ctx_t *plx_open(const plx_config_t *cfg);
void plx_close(plx_ctx_t *plx);
int plx_pub(plx_ctx_t *plx, const char *topic,
            const void *data, size_t len);
plx_sub_id_t plx_subscribe(plx_ctx_t *plx, const char *pattern,
                           plx_cb_t cb, void *ud);
int plx_unsubscribe(plx_ctx_t *plx, plx_sub_id_t id);
int plx_poll(plx_ctx_t *plx, int timeout_ms);
```

`procTX` 和 `procRX` 合计调用全部六个公共接口，并逐段注释用途。当前 `plx_open(NULL)` 使用默认上下文，每个上下文最多一个订阅；没有独立的 `plx_receive` 或内部接收线程。`plx_msg_t` 的 topic/data 只在当次回调内有效。

## 构建

只需要 GNU Make 和支持 C11/POSIX/Linux API 的 GCC 或 Clang，无需 CMake 或第三方库。

| 命令 | 产物 |
| --- | --- |
| `make debug` 或 `make` | `libplexus.so.0.0.0`、`plexusd`、`procTX`、`procRX` |
| `make release` | `libplexus.so.0.0.0`、`plexusd`，不含 demo |
| `make clean` | 删除整个 `build/` 目录 |

```sh
make clean
make debug
```

库文件位于 `build/lib/`，可执行文件位于 `build/bin/`；共享库同时生成 `libplexus.so.0` 和 `libplexus.so` 符号链接。两种模式共用 `build/`，切换模式或编译选项前应先执行 `make clean`。

### 后端 A/B 切换

Makefile 保持不变，产物名称也不变。默认使用 `PLX_BACKEND_EPOLL`，可以用以下两种方式切换：

```sh
# 默认 epoll 后端
make clean
make debug

# 原生 io_uring 后端：仅覆盖宏，不增加 -luring
make clean
make debug CPPFLAGS="-DPLX_BACKEND=PLX_BACKEND_IO_URING"
```

也可以直接修改 `src/lib/backend_config.h` 中的 `PLX_BACKEND` 默认值；头文件依赖会触发重编译。通过命令行覆盖宏时必须先 `make clean`，因为 Make 不会自动跟踪编译参数变化。两种后端都生成并直接覆盖同一组 `build/lib/` 和 `build/bin/` 产物。

`io_uring` 后端使用原始 Linux 系统调用和内核 UAPI 头文件，要求内核提供 `SENDMSG/RECVMSG/LINK_TIMEOUT`（SENDMSG/RECVMSG 自 Linux 5.3 起提供，LINK_TIMEOUT 自 Linux 5.5 起提供，因此本实现最低需要 5.5），建议使用受维护的 6.x LTS。内核还必须启用 `CONFIG_IO_URING`，且不能被 `io_uring_disabled` 或 seccomp 禁止。发送 socket 为非阻塞；`plx_pub` 在至少一个订阅端点队列满时返回 `PLX_ERR_AGAIN`（io_uring 仍会等待发送 CQE 后才返回）。发生无法安全回收请求的异常时，后端会关闭 ring、取消请求并失效该上下文；此时应重新调用 `plx_open`。

## 运行 demo

```sh
# 先启动 RX 并确认订阅就绪，再运行 TX；脚本不启动 plexusd。
sh script/run_demo.sh
```

脚本等待 RX 完成订阅后启动 TX。RX 在 `plx_poll` 中收到事件并执行回调，校验 topic、长度和原始字节；随后退订并退出。成功时脚本输出 `Plexus direct-delivery demo passed.`，日志保存在 `build/procRX.log` 和 `build/procTX.log`。

也可以手动依次运行：

```sh
./build/bin/procRX
# 另一个终端：
./build/bin/procTX
```

必须先让 RX 完成订阅再发布；当前没有历史消息缓存，提前发布的数据不会在订阅后补收。

默认 epoll 后端与 io_uring 后端均已在 Linux 本机通过 `make debug` 和 `sh script/run_demo.sh` 验证；切换后端前必须先执行 `make clean`，避免复用旧对象文件。

## 持续集成

[Debug Build 工作流](.github/workflows/debug.yml) 在每次 `push` 时检查**最新提交**的提交说明；只有其中存在完全独立的 `action: debug` 行，才在 `ubuntu-latest` 使用 GCC 执行 Debug 构建，也支持手动触发。

该关键字行前面必须是换行，不能作为第一行；后面必须是换行或提交说明结尾，且不能有多余空格或其他字符。例如：

```text
实现直接发布订阅和回调 demo

action: debug
```

C 编译启用 `-Werror`，链接器启用 `--fatal-warnings`。Action 依次构建默认 epoll 和宏覆盖的 io_uring 后端，每次检查共享库、两个符号链接以及 `plexusd`、`procTX`、`procRX`；第二次构建直接覆盖同名产物。当前 Action 不自动运行两进程 demo。

## 基本约定

- 核心代码使用 C11，公开符号使用 `plx_` / `PLX_` 前缀。
- 错误通过明确返回值传递，lib 不直接终止调用进程。
- 当前 `AF_UNIX` 实现只是无共享内存的初版验证载体；后续共享内存与 eventfd 实现应替换 lib 内部数据面，而不是恢复 daemon 中转。
- 未执行、环境不支持或跳过均不得记为通过。
- C 代码的命名、格式、注释、变量声明、函数单一出口和返回值检查以 [doc/coding-standards.md](doc/coding-standards.md) 为准。

详细实现和限制见 [doc/development-guide.md](doc/development-guide.md)；当前评审确认的边界问题见 [doc/known-limitations.md](doc/known-limitations.md)；公共 API 的用法和示例见 [doc/api-usage.md](doc/api-usage.md)；编码规范见 [doc/coding-standards.md](doc/coding-standards.md)。
