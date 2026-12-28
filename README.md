# Plexus

Linux 本机发布/订阅中间件，当前版本 **v0.3.1**（共享内存协议 **v13**）。
公共 API 保持简单，数据面只有一条实现：由 `plexusd` 统一分配全局 arena，lib 在固定 topic ring 中直接收发。

- **共享内存数据面**：`plexusd` 是本机唯一分配者，lib 通过映射后的固定 ring 直接读写；
- **控制 socket 只服务于 `plx_topic_init`**：daemon 不接触业务 payload；
- **无共享订阅槽（no-slot）**：同一 topic 的多个订阅者共享一份 ring，各自在进程本地维护读游标，不做按订阅者复制；
- **固定 4 槽 SeqLock + 默认 `direct` 直唤**：发布端通过原子控制字 `ctrl` 抢占非 active 空闲槽，写完切 `active_idx` 并仅在有入睡读者时直接 `FUTEX_WAKE`；保留 daemon 合并唤醒模式作为高扇出回退。

## 当前版本（v0.3.1 / 协议 v13）

- **布局**：`PLX_SHM_SLOT_COUNT=4`、`sizeof(plx_shm_ring_t)=448 B`、`sizeof(plx_shm_slot_t)=4160 B`、`payload` 64 B 对齐；最小区域 `17088 B`（4 KiB 页对齐后 `20480 B`）。
- **并发发布**：单一原子控制字 `ctrl` 维护 `active_idx`（2 bit）、`slot_owner[0..3]`（各 9 bit，`connection_id + 1`）与 `ctrl_gen`（26 bit）；发布者抢占非 active 空闲槽，奇数 `seq` 写入、偶数 `seq` 提交，仅在 `version > active_ver` 时切换 `active_idx`。
- **拷贝路径**：payload 默认使用 `memcpy`，可通过 `-DPLX_STRICT_ATOMIC_COPY` 切回 64 位原子字拷贝。
- **通知模式**：默认 `direct`（发布者 `seq_cst` 递增 `doorbell` 后检查 `armed` 直唤）；同核 ping-pong RTT p50 从 v0.3.0 的 ~1216 µs 降至 ~6.9 µs，跨核从 ~1208 µs 降至 ~59.4 µs。64+ 订阅者高吞吐 fanout 可设置 `PLXD_NOTIFY_MODE=adaptive|immediate|spin|timed` 切回 daemon 合并唤醒。
- **资源名升级**：arena/socket/lock 升级为 `v13`（`/plx-<uid>-arena-v13`、`/tmp/plx-<uid>-daemon-v13.{sock,lock}`），daemon 与客户端需一起重启。
- **断连回收**：daemon 扫描 `ctrl` 的 `slot_owner`，清理半写槽归属（奇数 `seq` 绝不提升为 active），对偶数 `seq` 新版本补推进为 `active_idx`，并清除该连接在等待位图中的 bit。

## 演进摘要

| 版本 | 核心变化 |
| --- | --- |
| v0.3.1 | 协议 v13：固定 4 槽 SeqLock 池、`ctrl` 单原子控制字、默认 `memcpy` 与 `direct` 直唤，保留 daemon 合并模式回退；修复索引墓碑、topic 记录复用、`plxd_extend_arena` 失败回滚及 `waiters` 统计口径 |
| v0.3.0 | 协议 v12：no-slot 架构，移除共享订阅槽与读游标，改为每 topic 256-bit 等待位图、独立 `doorbell`、`futex_waitv`（`CLOCK_MONOTONIC`）与写者断连回收 |
| v0.2.0 | 协议 v6：引入 daemon 合并通知面、topic 级门铃与四模式通知配置 |
| v0.1.x | 收敛为单一共享内存数据面，实现多订阅、最新值语义、进程级长连接、topic 引用计数、空闲区域复用与 perf 工具适配 |

v0.3.1 仍是单机版本，不包含 daemon 崩溃恢复、topic 老化/主动缩容、跨节点传输和恶意客户端防护。
后续规划见 [Feature List](doc/feature-list.md)，运行时流程见 [运行时流程图](doc/runtime-flow.md)。

## 语言与编码规范

源码风格遵循 [编码规范](doc/coding-standards.md)：局部变量在函数开头集中声明、单一出口、
`goto` 统一清理，按 C89 风格执行，不采用 C11 允许的语句间混合声明。
构建工具链使用 C11，因为共享 ring 依赖 `<stdatomic.h>`、`_Atomic`、`_Alignas` 和 `_Static_assert`。

## 目录

```text
Plexus/
├── inc/plexus/           公共 API
├── src/
│   ├── lib/              公共层、共享内存后端与控制/ring 协议
│   └── daemon/           全局 arena 分配器与可选 notifier
├── demo/
│   ├── procTX/           初始化 topic 并发布
│   └── procRX/           初始化同一 topic、订阅并校验
├── script/               双进程 + daemon 演示脚本
├── tests/                确定性回归测试与一键入口（run_regress.sh）
├── perf/                 多 topic / 多进程组压测工具
└── doc/                  设计、API、开发指南、验证记录、CI 清单与已知限制
```

## 公共接口

`plx_open`、`plx_close`、`plx_topic_init`、`plx_pub`、`plx_topic_stats`、`plx_subscribe`、`plx_unsubscribe`、`plx_poll`。

发布与订阅前必须先初始化 topic：

```c
plx_topic_init(plx, "demo.basic", 64u * 1024u);
```

`max_size` 是整个 topic ring 区域的总字节上限，不是 payload 大小（v13 最小 `17088 B`，4 KiB 页对齐后 `20480 B`）。
daemon 按页对齐，首次分配后不动态扩容；同一 topic 重复初始化必须使用相同大小。

## 构建

```sh
make clean && make debug
```

产物：

```text
build/lib/libplexus.so.0.3.1   # 版本化库文件
build/lib/libplexus.so.0       # SONAME 链接
build/lib/libplexus.so         # 开发链接
build/bin/plexusd
build/bin/procTX               # Debug
build/bin/procRX               # Debug
```

release 只构建库与 daemon：`make clean && make release`。

更严格的本地检查：

```sh
make clean && make debug CC=gcc \
  CFLAGS='-std=c11 -O0 -g3 -Wall -Wextra -Wpedantic -Werror -fPIC -pthread' \
  LDFLAGS='-Wl,--fatal-warnings'
```

## 运行与测试

```sh
sh script/run_demo.sh          # 双进程双 topic 基础收发
sh tests/run_regress.sh        # 20 项确定性回归（含 150 进程扇出与断连回收）
```

压测工具：

```sh
make -C perf
perf/script/run_perf.sh --topics a,b --rate 20000 --size 256 --duration 5
perf/script/run_topology.sh --cpus 0,1 --writers 1 --subscribers 2 --rate 50000
```

回归用例说明见 [tests/README.md](tests/README.md)，压测参数与 CSV 口径见 [perf/README.md](perf/README.md)。

## 文档索引

| 文档 | 说明 |
| --- | --- |
| [shared-memory-design.md](doc/shared-memory-design.md) | 协议 v13 全局 arena、4 槽 SeqLock 与通知设计 |
| [runtime-flow.md](doc/runtime-flow.md) | 控制面、订阅/发布/轮询与唤醒的运行时流程 |
| [api-usage.md](doc/api-usage.md) | 公共 API、错误码、容量参数与完整示例 |
| [development-guide.md](doc/development-guide.md) | 模块分层、约束、构建验证与调试边界 |
| [coding-standards.md](doc/coding-standards.md) | C89 风格代码规范与审查清单 |
| [known-limitations.md](doc/known-limitations.md) | 当前版本已知限制与验证边界 |
| [ci-checklist.md](doc/ci-checklist.md) | 正式 CI 验收项与通过标准 |
| [verification.md](doc/verification.md) | v0.3.1 实测结果与历史版本验证摘要 |
| [feature-list.md](doc/feature-list.md) | v0.3.x ~ v1.0.0 增量规划 |

## 验证说明

GitHub Action 仅在 commit message 第二行起出现独立行 `action: debug`（或手动触发）时运行，
当前只验证严格编译、产物与 `script/run_demo.sh`（及 perf 构建），不等于并发或异常路径验收。
v0.3.1 的功能回归与性能对比结果见 [验证记录](doc/verification.md)。
