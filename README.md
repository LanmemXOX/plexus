# Plexus

Linux 本机发布/订阅中间件，当前版本 **v0.3.0**。公共 API 与 demo 保持简单，数据面只有一条实现：
由 `plexusd` 统一分配全局 arena，lib 在固定 topic ring 中直接收发。

- **共享内存数据面**：`plexusd` 是本机唯一分配者，lib 通过映射后的固定 ring 直接读写；
- 控制 socket 只服务于 `plx_topic_init`，daemon 从不接触业务 payload；
- 同一 topic 的多个订阅者共享一份 ring，各自维护读游标，不做按订阅者复制；
- 后端实现位于 `src/lib/backend_shm.c`，文件名与实现一致，不再保留历史名称。

## v0.3.0：no-slot 架构（协议 v12）

v0.3.0 在 v0.2.6 之上移除共享内存中的订阅槽表，改用进程本地读游标，并重做多写者安全：

- ring 头不再包含 `subscribers[]`、`max_subscribers`、`active_subscribers`；
- 每个订阅在进程本地保存 `cursor`，新订阅与重订都从当前**已提交位置**起步，不读历史；
- 订阅注册/退订不再加 arena 分片锁，订阅数不再受固定 16 槽限制；
- 等待者改为每 topic 的**连接位图**（256 bit，覆盖 daemon 全部连接），每个去重 ring 独立置/清位，
  daemon 在连接断开时清位，因此不存在计数残留；`plx_topic_stats.waiters` 是位图的 popcount；
- `plx_poll` 用上下文原子 guard 拒绝重入与并发 poll（返回 `PLX_ERR_BUSY`）；
- 控制面 I/O 失败会让上下文失效并清空连接 ID：已有映射不得再写位图或 claim，
  所有接口返回 `PLX_ERR_PROTO`，调用方必须重新 `plx_open`；
- 发布区分 `reserve_pos`（预留）与 `committed_pos`（最新已提交），读者只读已提交点，
  乱序完成不会让最新位置倒退；
- 消息槽使用带 owner 的独占 claim：只有“空槽，或槽内位置早于本次位置且早于 `committed_pos`”
  才允许覆盖，因此暂停写者不会回写绕环新数据，最后一个已提交样本也不会被覆盖；
  没有可用槽时 `plx_pub` 有界返回 `PLX_ERR_BUSY`；
- 写者崩溃后 daemon 在断连时回收：仍 `WRITING` 的槽清成空槽（绝不提升半写数据），
  已完成但未推进的槽补推进 `committed_pos`，并对该连接持有的 topic 做一次兜底唤醒
  （不改 `wake_seq`，不污染 publishes 计数）；
- payload 按 64 位原子字读写，写前 release fence、读后 acquire fence + claim 二次校验；
- 共享内存协议升级到 v12（arena/socket/lock 名称同步变更），daemon 与客户端需一起重启，
  旧映射会因协议版本与代际校验被拒绝；
- v12 把真正的 futex 等待字独立为 `doorbell`：发布与断连兜底都递增它，
  `wake_seq` 只作 publishes 统计，避免“只做 FUTEX_WAKE”造成的漏唤醒；

同时修复了两个影响等待有效性的问题：

- `futex_waitv` 的 timeout 是绝对截止时间，第 5 个系统调用参数是 clockid，必须传 `CLOCK_MONOTONIC`；
- `plx_poll` 交付过数据后立即返回，不再补扫或继续阻塞；多订阅扫描改为轮转起点，
  满批或本轮未扫描任何订阅时不推进轮转起点。

回归用例与一键入口见 [tests/README.md](tests/README.md)。

## 版本状态

v0.3.0 正式发布，no-slot 架构落地（协议 v12）：

- 共享内存不再保存订阅槽与读游标，单 topic 订阅数不再受 16 槽限制；
- 等待者改为每 topic 连接位图，断连清位，无计数残留；
- 发布区分预留与已提交位置，槽位独占 claim，最后一个已提交样本受保护；
- 独立 futex 等待字 `doorbell`，发布与断连兜底都不会漏唤醒；
- `plx_poll` 拒绝重入与并发调用，`plx_pub` 在没有可覆盖槽位时有界返回 `PLX_ERR_BUSY`；
- 协议 v12 与旧客户端不兼容，daemon 与客户端需一起重启；
- 回归用例见 `tests/`，验证记录见 `doc/verification.md`。

v0.2.0 正式发布，通知面架构收口：

- 发布者只写共享内存：payload、`write_pos`、`wake_seq`、dirty；
- daemon 扫描 dirty topic，按 topic 合并后执行一次 `FUTEX_WAKE`；
- 订阅者等待 topic 级门铃，多 topic 使用 `futex_waitv`；
- 发布热路径没有每包 `flock` 和 per-subscriber futex；
- 8 核 150 订阅进程、4W4S × 1Mpps、4W × 16T × 150S × 1.6Mpps 验收通过；
- 共享内存协议版本为 v6，daemon 与客户端需一起重启。

v0.1.10 在 v0.1.9 基础上完成：

- daemon 控制连接上限提升到 256，支持 150 个订阅进程；
- 拓扑脚本支持订阅者超过 16 时按 topic 分片；
- 8 核 × 50 / 100 / 150 订阅进程验收通过，writer pps 未随订阅者数坍塌；
- 16 topic × 16 subscriber 下 writer CPU 从 v0.1.5 的 63.7% 降到 9.7%；
- 4W4S × 1Mpps 与 4W × 16T × 150S × 1.6Mpps 均 `duplicates=0`。

v0.1.9 在 v0.1.8 基础上完成：

- daemon 支持 adaptive / immediate / spin / timed 四种通知模式；
- adaptive 在低 fanout 时缩短扫描窗口，高 fanout 时保持 200µs 合并窗口；
- 多 topic 订阅者使用 `futex_waitv` 同时等待多个 topic 门铃；
- 新增 `plx_topic_stats`，可读取 publishes / notifications / wakes / waiters；
- 共享内存协议升级到 v6。

v0.1.8 在 v0.1.7 基础上完成：

- 发布热路径删除每包 `flock`，只写 slot / `write_pos` / `wake_seq` / dirty；
- 发布不再调用 futex，也不遍历订阅者；
- 订阅注册仍保留独占锁，用于槽位登记；
- 4W4S × 1Mpps 回归 `duplicates=0`。

v0.1.7 在 v0.1.6 基础上完成：

- 订阅者改为等待 topic 级 `wake_seq` 门铃，不再每包唤醒每个订阅者；
- daemon 扫描 dirty topic，按 topic 合并后执行一次 `FUTEX_WAKE`；
- `waiter_count` 登记等待者，发布热路径仍只写共享内存；
- 1W1S / 1W4S / 1W16S 均可收到最新值。

v0.1.6 在 v0.1.5 基础上完成：

- 共享内存协议升级到 v5；
- ring 增加 topic 级 `wake_seq` / `waiter_count` / dirty；
- 消息槽增加写入中标记，读取端复制后二次校验，修复高并发覆盖竞态；
- 4W4S × 1Mpps 回归 `duplicates=0`。

v0.1.5 在 v0.1.4 基础上完成：

- perfTX/perfRX 改为单进程单上下文；
- perfRX 使用单上下文多订阅，plx_poll 一次分派全部订阅；
- perf 脚本按最新值语义校验：loss/gaps 只作覆盖统计，不再作为失败条件；
- 10 个小版本中的 v0.1.5 阶段收口完成。

v0.1.4 在 v0.1.3 基础上完成：

- daemon 增加空闲区域链表，topic 逻辑销毁后区域可物理复用；
- 相同大小 topic 反复创建/销毁不再持续扩大 arena；
- 共享内存协议继续保持 v4。

v0.1.3 在 v0.1.2 基础上完成：

- 控制面改为进程级长连接，一条连接注册任意数量 topic；
- daemon 维护 topic 引用计数，连接关闭时释放该进程引用；
- 引用归零后逻辑销毁 topic 记录；v0.1.4 已补物理区域复用；
- 共享内存协议版本提升到 v4。

v0.1.2 在 v0.1.1 基础上完成：

- 发布路径改为“写入 ring 即成功”，不再按慢订阅者背压；
- 订阅者 `plx_poll` 只取最新可读值，不逐条补发，不记录 gap；
- `PLX_ERR_AGAIN` 改名为 `PLX_ERR_BUSY`，旧名保留 deprecated alias；
- demo 双 topic 和最新值测试通过。

v0.1.1 在 v0.1.0 基础上完成：

- 单上下文多订阅：`plx_subscribe` 可多次调用，返回唯一订阅 ID；
- `plx_poll` 分派同一上下文内的全部订阅；
- demo 改为两个 topic，验证单上下文同时接收；
- API、运行时流程和 perf 说明同步。

v0.1.0 的初版目标保持有效：

- 收敛为单一共享内存数据面，`plexusd` 负责全局 arena 与固定 topic 区域分配；
- 公共 API、双进程 demo 和 perf 压测工具可用；topic 扩容验收点已整理为 CI 清单；
- 设计、API、开发指南、验证记录和已知限制文档齐全；
- 共享内存协议版本为 v6，库版本与本文档统一标记为 v0.2.0。

v0.2.0 仍是单机版本，不包含 daemon 崩溃恢复、topic 老化/主动缩容、跨节点传输和恶意客户端防护。
后续 v0.2.0 ~ v1.0.0 的功能规划见 [Feature List](doc/feature-list.md)。
当前 socket / poll / futex 的运行时关系见 [运行时流程图](doc/runtime-flow.md)。

## 语言与编码规范

源码风格遵循 [编码规范](doc/coding-standards.md)：局部变量在函数开头集中声明、单一出口、
`goto` 统一清理，按 C89 风格执行，不采用 C11 允许的语句间混合声明。

构建工具链使用 C11，因为共享 ring 依赖 `<stdatomic.h>`、`_Atomic`、`_Alignas` 和
`_Static_assert`；这是编译器语言标准要求，不作为源码书写风格。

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
├── script/               双进程 + daemon 演示脚本
├── perf/                 多 topic / 多进程组压测工具
└── doc/                  设计、API、验证记录、CI 清单、功能规划、运行时流程和已知限制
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
build/lib/libplexus.so.0.2.0   # 版本化库文件
build/lib/libplexus.so.0       # SONAME 链接
build/lib/libplexus.so         # 开发链接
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
初始化 `demo.basic` 和 `demo.second`；RX 在单个上下文中订阅两个 topic，TX 随后分别发布
五字节 `hello` 和 `world`。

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

## v0.2.0 已知限制

- 全局 arena 上限 1 GiB；topic 数只受 arena 与系统内存约束；
- v0.3.0 起单 topic 订阅数不再有固定上限；每个进程单上下文最多 64 个订阅；
- daemon 控制连接上限为 256；
- 未初始化 topic 的发布/订阅返回 `PLX_ERR_NOTFOUND`；
- 发布不因慢订阅者阻塞；订阅者只取最新可读值，中间消息可能被覆盖；
- 订阅者在等待中被强杀不会留下残留：等待位图由 daemon 在连接断开时清位，
  即使发布者连接仍存活，`waiters` 也会归零；
- 写者独占槽位期间被暂停或杀死时，其他写者最多绕开该槽继续发布；
  若没有可用槽（最后已提交样本必须保留），`plx_pub` 有界返回 `PLX_ERR_BUSY` 而不是阻塞；
- 不做 topic 老化/主动缩容、daemon 崩溃恢复或跨节点传输；
- 回调在 `plx_poll` 调用线程同步执行；回调内禁止 close 和 unsubscribe，重入 poll 返回 `PLX_ERR_BUSY`；
- 同一上下文的并发或回调内重入 `plx_poll` 返回 `PLX_ERR_BUSY`；读游标与等待位图都不做并发保护；
- 控制面 I/O 失败后上下文失效，需重新 `plx_open`，否则所有接口返回 `PLX_ERR_PROTO`。

详见 [共享内存设计](doc/shared-memory-design.md)、[API 使用说明](doc/api-usage.md) 和 [已知限制](doc/known-limitations.md)。

## 验证边界

本工作区已在 16 vCPU Linux 容器（Linux 6.8、GCC 15.2）完成 v0.1.0 发布复测：
严格 `-Werror` Debug 构建、demo、257/769/1025/1537 topic 扩容测试和 perf 冒烟；
复测日期 2026-12-01，命令与实际输出见 [验证记录](doc/verification.md)。

v0.1.1 开发验证（2026-12-03）覆盖：严格 Debug 构建、双 topic demo、
单上下文多订阅/按 ID 退订临时测试、perf 构建与冒烟。
v0.1.2 开发验证（2026-12-03）覆盖：严格 Debug 构建、双 topic demo、
最新值只取最后一条、错误码改名；perf 工具只验证构建，完整性适配待 v0.1.5。
v0.1.3 开发验证（2026-12-03）覆盖：进程级控制连接、topic 引用计数、
关闭后逻辑销毁（topic_count 1→0）；demo 和最新值测试保持通过。
v0.1.4 开发验证（2026-12-03）覆盖：逻辑销毁后相同大小 topic 复用区域，
arena mapped_size 保持 69632，没有持续增长。
v0.1.5 开发验证（2026-12-03）覆盖：perfTX/perfRX 单上下文多订阅、
run_perf 与 run_topology 冒烟按最新值语义通过。
v0.1.6 开发验证（2026-12-03）覆盖：协议 v5、topic doorbell 字段、
槽位写入中标记与读取二次校验；4W4S × 1Mpps duplicates=0。
v0.1.7 开发验证（2026-12-03）覆盖：daemon 扫描 dirty topic 并按 topic 唤醒、
订阅者等待 topic 门铃、1W1S / 1W4S / 1W16S 最新值接收。
v0.1.8 开发验证（2026-12-03）覆盖：发布路径删除 flock 和 futex，
4W4S × 1Mpps duplicates=0，demo 与 perf 冒烟通过。
v0.1.9 开发验证（2026-12-03）覆盖：adaptive/immediate/timed/spin 模式、
16 topic futex_waitv、通知统计、4W4S × 1Mpps duplicates=0。
v0.1.10 开发验证（2026-12-03）覆盖：8 核 50/100/150 订阅进程、
4W × 16T × 150S × 1.6Mpps、payload/topic/writer 矩阵，全部 `duplicates=0`。
原独立扩容测试已在 v0.1.0 发布后移除，后续 CI 验收点见 [CI 清单](doc/ci-checklist.md)。
v0.2.0 的 8 核 / 2 核压力矩阵、单核上限和 A/B ping-pong 特例见
[压力测试报告](doc/stress-v0.2.0.md)。
该记录不写死提交哈希，需要精确对应版本时以文件内记录的版本、日期与环境为准。

GitHub Action 只在 commit message 第二行起出现独立行 `action: debug`（或手动触发）时构建
并运行 demo，编译通过不等于并发或异常路径验收。
