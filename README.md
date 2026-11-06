# Plexus

Plexus 是一个处于初版开发准备阶段的 C 语言通信中间件项目。长期方向是在 Linux 节点内提供基于共享内存的发布/订阅通信，并在后续版本扩展到跨节点通信；当前仓库包含最小 Hello World 示例和构建入口，**尚无中间件业务实现**。

## 首版目标

首个开发迭代完成同节点、两进程、单发布者对单订阅者的 raw bytes 消息闭环，并用可重复的 demo 验证正确性、容量边界及进程退出行为。这个范围是后续开发的起点，不代表完整 MVP 或跨节点产品已经交付。

跨节点转发、plexusd 完整能力、keyed state、自动发现、可靠传输、分片/聚合、通用 RPC 和语言绑定均不属于首版范围。

## 仓库状态

- 已建立：目录骨架、单一 `Makefile` 构建入口、三种构建目标、接口与编码约定、demo 验收目标。
- 已提供：一个临时公共函数、`plexusd` 与两个 demo 的 Hello World 入口，以及最小脚本示例；这些代码只用于保持目录完整和打通构建链路，不代表发布/订阅功能。
- 构建过程不生成占位源码，也不需要 CMake 或其他外部构建系统；Make 会编译各源码目录中的 `.c` 文件。**尚未执行编译或运行验证。**
- 历史项目的实验代码和性能结果不会直接作为本仓库实现或验收依据。

## 目录

```text
Plexus/
├── doc/            项目说明、开发指导
├── inc/plexus/     对外 C 头文件（当前仅含临时 Hello World 接口）
├── src/
│   ├── lib/        库实现 -> libplexus.so
│   └── daemon/     每节点常驻专有进程 -> plexusd
├── demo/
│   ├── procTX/     发送端 demo 进程 -> procTX
│   └── procRX/     接收端 demo 进程 -> procRX
├── script/         构建、检查与 demo 运行入口
└── Makefile        唯一构建入口
```

## 构建

在 Linux 上安装 GNU Make 和 GCC 或 Clang 即可，无需 CMake。默认使用 `cc`、C11 和严格警告；可在命令行覆盖 `CC`、`CFLAGS`、`CPPFLAGS`、`LDFLAGS` 或 `LDLIBS`。

| 命令 | 产物 |
| --- | --- |
| `make debug` 或 `make` | `build/lib/libplexus.so.0.0.0`、`build/bin/plexusd`、`build/bin/procTX`、`build/bin/procRX` |
| `make release` | `build/lib/libplexus.so.0.0.0`、`build/bin/plexusd`，不含 demo |
| `make clean` | 删除整个 `build/` 树及其中所有产物 |

```sh
# debug：共享库 + 专有进程 + 两个 demo 进程
make debug

# release：共享库 + 专有进程，不含 demo
make release

# 清除全部构建产物
make clean
```

共享库还会生成 `libplexus.so.0` 和 `libplexus.so` 两个符号链接；可执行文件带有 `$ORIGIN/../lib` 的运行时库搜索路径。源文件按 `src/lib`、`src/daemon`、`demo/procTX`、`demo/procRX` 分组，目录中新增的 `.c` 文件会在下次执行 Make 时纳入构建。

> `build/` 是两种模式共用的目录，**切换模式或修改编译选项前请先 `make clean`**，避免复用旧模式的对象文件。GitHub Actions 已完成一次真实 Debug 构建与产物检查；本机仍未执行编译，demo 功能也未验收。

## 持续集成

[Debug Build 工作流](.github/workflows/debug.yml) 在每次 `push` 时检查**最新提交**的提交说明；只有其中存在完全独立的 `action: debug` 行，才在 `ubuntu-latest` 使用 GCC 执行 Debug 构建，也支持手动触发。该关键字行前面必须是换行，不能作为第一行；后面必须是换行或提交说明结尾，且不能有多余空格或其他字符。没有该关键字时，构建和产物检查步骤会跳过。

```text
更新中间件代码

action: debug
```

C 编译启用 `-Werror`，链接器启用 `--fatal-warnings`，因此任何警告或错误都会使任务失败；构建后还会检查共享库、两个符号链接和三个可执行文件是否存在。

## 开始开发

先阅读 [开发指导](doc/development-guide.md)，确认其中的首版边界和开放问题，再按阶段 0 补齐公共 API 草案和实现源文件。

## 基本约定

- 首版面向 Linux，核心代码使用 C11；公开符号使用 `plx_` / `PLX_` 前缀。
- 共享内存布局不暴露宿主指针，热路径不做隐式内存分配。
- 错误通过明确返回值传递，不在库内直接终止调用进程。
- 未执行、环境不支持或跳过均不得记为通过。
- 每次提交同步更新相关文档和未决项状态。

详细范围、模块职责、接口约定及开发步骤见 [doc/development-guide.md](doc/development-guide.md)。
