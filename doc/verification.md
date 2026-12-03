# 验证记录

> 历史说明：本文验证对象为 v0.1.0。v0.1.1 起 demo 改为两个 topic、单上下文多订阅，
> 订阅 ID 不再恒为 1，重复订阅同一 topic 不再返回错误；当前 API 行为以
> [API 使用说明](api-usage.md) 为准。

## 代码与环境

- 验证对象：Plexus v0.1.0，`main` 分支的共享内存后端
  （共享内存协议版本 `PLX_SHM_PROTOCOL_VERSION = 3`），仓库中不再包含 epoll / io_uring
  数据面实现。
- 环境：Linux `6.8.0-111-generic`，16 vCPU，GCC 15.2.0，x86_64；初始验证日期 2026-11-26，
  v0.1.0 发布复测日期 2026-12-01。
- 说明：以下命令都在工作区根目录执行，`build/` 不作为提交内容。

## 构建与 demo

```sh
make clean && make debug CC=gcc \
  CFLAGS='-std=c11 -O0 -g3 -Wall -Wextra -Wpedantic -Werror -fPIC -pthread' \
  LDFLAGS='-Wl,--fatal-warnings'
sh script/run_demo.sh
```

构建结果：`0 warning`，生成 `build/lib`、`build/bin`，产物为 `libplexus.so.0.1.0`、
`libplexus.so.0`、`libplexus.so`、`plexusd`、`procTX`、`procRX`。demo 输出：

```text
procRX: subscribed to demo.basic
procRX: topic=demo.basic, received=5 bytes, valid=yes
procTX: topic=demo.basic, published=5 bytes
Plexus demo passed.
```

`make clean && make release` 只生成库与 daemon（`Release artifacts: build/lib build/bin`），
`build/bin` 下没有 demo 可执行文件。

## perf 冒烟

```sh
make -C perf clean
make -C perf CC=gcc \
  CFLAGS='-std=c11 -O2 -g -Wall -Wextra -Wpedantic -Werror -fPIC -pthread'
sh perf/script/run_perf.sh --no-build --topics-per-group 2 --rate 20000 \
    --size 256 --duration 1 --repeat 1 --warmup-ms 100
sh perf/script/run_topology.sh --no-build --cpus 0 --writers 1 \
    --subscribers 1 --topics 1 --rate 5000 --size 256 --duration 1 \
    --repeat 1 --warmup-ms 100
```

`run_perf.sh`：2 topic × 20000 pps × 1 s，tx/rx 各 40,000 包，`loss=0`、`tx_pub_errors=0`、
`seq_gaps=0`、`malformed=0`，`aggregate_rx_pps=39991.7`，p50/p95/p99/max =
0/0/2/242 µs，末行 `perf comparison passed (1 round(s)); logs removed`。

`run_topology.sh`：writer 5,000 包 / 4,998.4 pps / `pub_errors=0`；subscriber 5,000 包 /
5,000 unique / `duplicates=0` / `gaps=0` / 4,997.1 pps / p99 = 46 µs / `done=1 valid=1`；
`completeness: pass`、`consistency: pass`，末行 `perf-topology passed (1 round(s))`。

两个脚本均通过 `bash -n` 语法检查。

## topic 扩容测试（v0.1.0 发布时）

```sh
sh script/test_shm_topic_growth.sh
```

> 该测试程序及驱动脚本已在 v0.1.0 发布后从仓库移除；后续 CI 应按
> [CI 验收清单](ci-checklist.md) 重新实现等价覆盖。以下保留当时的实际输出记录。

当时脚本为每个边界值启动独立的 `plexusd`，运行 `test/shm_topic_growth.c`。测试使用的单 topic
区域大小由 `src/lib/shm_protocol.h` 的布局在编译期算出：

```c
#define TEST_TOPIC_SIZE \
    ((size_t)(sizeof(plx_shm_ring_t) + \
              ((size_t)PLX_SHM_MIN_SLOTS * sizeof(plx_shm_slot_t))))
```

v3 布局下 `sizeof(plx_shm_ring_t)` 为 4288 B、`sizeof(plx_shm_slot_t)` 为 4112 B、
`PLX_SHM_MIN_SLOTS` 为 2，因此最小区域为 12512 B。实际输出：

```text
N=257 init=ok repeat=ok diff_size=ok pubsub=3
N=769 init=ok repeat=ok diff_size=ok pubsub=3
N=1025 init=ok repeat=ok diff_size=ok pubsub=3
N=1537 init=ok repeat=ok diff_size=ok pubsub=3
shared-memory topic growth tests passed.
```

当时覆盖内容：

- `257` 和 `769`：验证解除全局 256 topic 限制后，超过旧上限仍能初始化并收发。
- `1025`：跨越初始 1024 条记录/索引容量，触发动态记录数组和哈希索引扩容。
- `1537`：跨越索引 75% 负载阈值，触发第二次哈希索引重建。
- 每个规模都初始化全部 topic，并对首、中、尾 topic 重复 init（相同大小成功）、使用不同
  `max_size`（必须返回 `PLX_ERR_INVAL`），再执行一次真实 `plx_pub`/`plx_subscribe`/`plx_poll`。
- 原始日志由脚本写入 `build/test-logs/test-<N>.log` 和 `build/test-logs/plexusd-<N>.log`；
  `build/` 已在 `.gitignore` 中，不作为提交内容。

## 未覆盖范围

本验证覆盖编译、demo、动态 topic 扩容、基本收发和 perf 冒烟，不覆盖多进程长时间并发、
异常退出/崩溃恢复、恶意客户端、`mmap/flock` 故障注入或生产容量验收；这些仍以
`doc/known-limitations.md` 为准。

## v3 优化后的补充回归（已完成）

本次共享协议升级为 v3，必须重启 daemon 和全部客户端。以下项目已在 2026-11-24 的 16 vCPU
Linux 容器（Linux 6.8、GCC 15.2）上实际执行（第 1–5 项在同一天的头一轮 v3 验证中执行，
第 6–7 项在随后一轮执行；两轮均针对同一份 v3 协议代码，其后的提交只调整测试常量、perf 与文档，
不改库代码），探针程序临时编译于 `/tmp`，不进入仓库：

1. **运行态不唤醒**：用 `LD_PRELOAD` 拦截 `syscall` 统计 `SYS_futex`。订阅者持续消费时只出现
   `FUTEX_WAIT=1`、发布者 `FUTEX_WAKE=0`；订阅者阻塞在 `plx_poll(5000)` 后 1 s 发布，实测
   `waited_ms=1041 count=1`、发布侧 `FUTEX_WAKE=1`；`plx_poll(-1)` 无限等待 800 ms 后发布，
   `waited_ms=829 count=1`、`FUTEX_WAKE=1`。说明 `waiting` 条件唤醒真实生效且不产生空唤醒。
2. **等待/超时边界**：`plx_poll(200)` 无消息时返回 0、耗时 201 ms；`plx_poll(0)` 立即返回 0、
   耗时 0 ms；发布与 poll 交替 2000 轮为 `hit=2000 timeout=0 miss=0`。
3. **零长度与最大 payload**：`len=0` → `poll=1 len=0`；`len=4096` → `poll=1 len=4096 last=0x5A`；
   `len=4097` → `-1`（`PLX_ERR_INVAL`）。
4. **单订阅者背压**：65536 B 区域得到 14 个槽，第 15 次发布开始返回 `PLX_ERR_AGAIN`（-11），
   `drained count=14` 后可继续发布；v0.1.0 时同一上下文重复订阅返回 -1，第 17 个订阅者返回 -11（16 槽上限）。
5. **多线程收发**：单线程发布 + 主线程 poll 共 20000 包，`recv=20000 pub_ok=20000 again=184 err=0`。
6. **基准冒烟**：1 组 × 16 topic、100k pps、256 B、2 s → 3,200,000 包，逐进程
   `tx_pps=1,599,788.8`，`loss=0`、`tx_pub_errors=0`、`seq_gaps=0`、`malformed=0`，
   p99 = 0 µs、max 257.7 µs；4 组 × 16 topic、50k pps、256 B、3 s → 9,600,000 包，
   四组 `tx_pps` 合计 2,281,332（568,463–576,579/组），指标同样全部为 0，p99 = 3 µs、
   max 264.9 µs。两条均为 `perf comparison passed`。
7. **topic 区域下限**：`perfTX --print-topic-size-min` 输出 `12512`；`--topic-size 12288` 被脚本拒绝
   （`perf: --topic-size must be 12512..1073741824`，exit 2），`--topic-size 12512` 正常跑完
   2000 包、`loss=0`。同一 daemon 上用探针确认 `plx_topic_init` 的边界：`12511 → -1`、
   `12512 → 0`、`16384 → 0`，说明下限正好等于
   `sizeof(plx_shm_ring_t) + 2 × sizeof(plx_shm_slot_t)`，没有放宽校验。

未覆盖：多发布者同时写入同一 topic 的交错顺序、发布者被暂停时的队首阻塞、以及跨版本（v2 与 v3）
的基准对照，均未在本轮执行。

## 拓扑数据出处

T1/T2/T3 三类拓扑的完整压测数据由 `share-memory` 分支 @ `4d44060`（2026-11-25）在
`perf/` 入库后测得，口径与原始 CSV 说明见 [perf-topology-report.md](perf-topology-report.md)。
本次裁剪只删除 epoll 对照后端的代码与文档，没有重新运行整套拓扑矩阵，因此
`perf-topology-report.md` 中的数字仍是那次测量的结果，不应据此推算当前分支的新性能。

## v0.1.0 发布复测（2026-12-01）

在 16 vCPU Linux 容器（Linux 6.8、GCC 15.2）上，对 v0.1.0 重新执行了以下检查：

1. 严格 Debug 构建：`make debug` 使用 `-Werror -Wpedantic`，结果 `0 warning`；
   产物为 `libplexus.so.0.1.0`、`libplexus.so.0`、`libplexus.so`、`plexusd`、
   `procTX`、`procRX`。
2. `sh script/run_demo.sh` 输出 `Plexus demo passed.`。
3. 原 `script/test_shm_topic_growth.sh`（v0.1.0 发布后已移除）：257/769/1025/1537 四个规模全部
   `init=ok repeat=ok diff_size=ok pubsub=3`，末行 `shared-memory topic growth tests passed.`。
   后续 CI 验收项见 [CI 验收清单](ci-checklist.md)。
4. `run_perf.sh` 冒烟：2 topic × 20,000 pps × 1 s，tx/rx 各 40,000 包，
   `loss=0`、`tx_pub_errors=0`、`seq_gaps=0`、`malformed=0`，
   `aggregate_rx_pps=39987.9`，p50/p95/p99/max = 0/0/1/86 µs。
5. `run_topology.sh` 冒烟：writer 5,000 包 / 4,998.4 pps / `pub_errors=0`；
   subscriber 5,000 包 / 5,000 unique / `duplicates=0` / `gaps=0` / p99 = 48 µs；
   `completeness: pass`、`consistency: pass`，末行 `perf-topology passed`。

本轮未重新运行完整 T1/T2/T3 拓扑矩阵，也未补充崩溃恢复、长时间并发和故障注入验证；
这些边界仍以 [known-limitations.md](known-limitations.md) 为准。

## v0.1.1 开发验证（2026-12-03）

在 16 vCPU Linux 容器（Linux 6.8、GCC 15.2）上完成：

1. 严格 Debug 构建：`-Wall -Wextra -Wpedantic -Werror`，0 warning；
   产物为 `libplexus.so.0.1.1`、`libplexus.so.0`、`libplexus.so`、`plexusd`、
   `procTX`、`procRX`。
2. `sh script/run_demo.sh`：单上下文订阅 `demo.basic` 和 `demo.second`，
   两个 topic 各收到 5 字节并校验通过，末行 `Plexus demo passed.`。
3. 单上下文多订阅临时测试：两个订阅返回不同 ID；退订第一个后，
   第二个订阅仍可接收消息，退出码 0。
4. perf 构建与冒烟：2 topic × 20,000 pps × 1 s，40,000 包，
   `loss=0`、`pub_errors=0`、`seq_gaps=0`、`malformed=0`，
   `perf comparison passed`。

## v0.1.2 开发验证（2026-12-03）

1. 严格 Debug 构建：`-Wall -Wextra -Wpedantic -Werror`，0 warning；
   产物为 `libplexus.so.0.1.2`。
2. `sh script/run_demo.sh`：两个 topic 均通过。
3. 最新值测试：先发布 `a/b/c`，新订阅后 poll 不读历史；再发布 `d/e`，
   一次 poll 只收到最新的 `e`，第二次 poll 无消息，退出码 0。
4. 错误码：`PLX_ERR_BUSY = -11`，`PLX_ERR_AGAIN` 保留为 deprecated alias；
   发布路径不再返回 busy。
5. perf 工具只验证构建；其逐条完整性语义待 v0.1.5 适配。

## v0.1.3 开发验证（2026-12-03）

1. 严格 Debug 构建：`-Wall -Wextra -Wpedantic -Werror`，0 warning；
   产物为 `libplexus.so.0.1.3`，共享内存协议版本为 v4。
2. `sh script/run_demo.sh`：两个 topic 均通过。
3. 最新值测试：一次 poll 只收到最新的 `e`，第二次 poll 无消息。
4. 引用计数/逻辑销毁：一个进程 init `ref.topic` 并保持连接时，
   arena header `topic_count=1`；进程退出后连接关闭，daemon 逻辑销毁 topic，
   `topic_count=0`。
5. 进程级控制连接：同一上下文注册两个 topic 只使用一条控制连接。
6. perf 工具只验证构建；其逐条完整性语义待 v0.1.5 适配。

## v0.1.4 开发验证（2026-12-03）

1. 严格 Debug 构建：`-Wall -Wextra -Wpedantic -Werror`，0 warning；
   产物为 `libplexus.so.0.1.4`。
2. `sh script/run_demo.sh`：两个 topic 均通过。
3. 区域复用：先创建 64 KiB 的 `reuse.a`，arena header
   `topics=1 mapped=69632`；销毁后创建同大小 `reuse.b`，
   仍为 `topics=1 mapped=69632`，说明区域被复用而不是继续扩展。
4. 最新值测试和 topic 引用计数测试保持通过。
5. perf 工具只验证构建；其逐条完整性语义待 v0.1.5 适配。

## v0.1.5 开发验证（2026-12-03）

1. 严格 Debug 构建：`-Wall -Wextra -Wpedantic -Werror`，0 warning；
   产物为 `libplexus.so.0.1.5`。
2. `sh script/run_demo.sh`：两个 topic 均通过。
3. perfTX/perfRX 已改为单进程单上下文；perfRX 用单上下文多订阅。
4. `run_perf.sh` 冒烟：2 topic × 5,000 pps × 1 s，`perf comparison passed`；
   `tx_pub_errors=0`、`malformed=0`，loss/gaps 作为最新值覆盖统计。
5. `run_topology.sh` 冒烟：1 writer × 2 subscribers × 5,000 pps，
   `completeness: pass`、`consistency: pass`，`perf-topology passed`。
6. 最新值、topic 引用计数、区域复用测试保持通过。

## v0.1.6 开发验证（2026-12-03）

1. 严格 Debug 构建：`-Wall -Wextra -Wpedantic -Werror`，0 warning；
   产物为 `libplexus.so.0.1.6`，共享内存协议版本为 v5。
2. `sh script/run_demo.sh`：两个 topic 均通过。
3. ring 增加 topic 级 `wake_seq` / `waiter_count` / `dirty`；协议 v5 使用
   `arena-v5` / `daemon-v5` 资源名。
4. 消息槽写入前设置 `PLX_SHM_SLOT_WRITING`，读取端复制 payload 后二次校验
   `sequence`，覆盖写竞态下丢弃撕裂读取。
5. `run_topology.sh` 4 writers × 4 subscribers × 1 topic × 1Mpps 回归：
   4 个订阅者均 `duplicates=0`、`ooo=0`、`valid=1`，`consistency: pass`。
6. 发布热路径本批次仍保留 `flock` 和 per-subscriber 唤醒，下一批次继续解耦。

## v0.1.7 开发验证（2026-12-03）

1. 严格 Debug 构建：`-Wall -Wextra -Wpedantic -Werror`，0 warning；
   产物为 `libplexus.so.0.1.7`。
2. `sh script/run_demo.sh`：两个 topic 均通过。
3. 订阅者改为等待 ring 的 topic 级 `wake_seq`；`waiter_count` 在进入
   `FUTEX_WAIT` 前递增、退出后递减，等待前重新检查全部订阅以处理 lost wake。
4. daemon 每 200µs 扫描 active topic，对 `dirty` 做 exchange；存在等待者时
   每个 topic 在一个扫描窗口内只执行一次 `FUTEX_WAKE(INT_MAX)`。
5. `run_topology.sh` 1W1S / 1W4S / 1W16S × 200kpps：全部 `done=1 valid=1`、
   `duplicates=0`、`ooo=0`，`completeness: pass`、`consistency: pass`。
6. `run_topology.sh` 4W4S × 1Mpps × 3s：4 个订阅者均 `duplicates=0`、
   `ooo=0`，`consistency: pass`；发布聚合约 2.42Mpps。
7. `run_perf.sh` 2 topic × 20kpps 冒烟：`perf comparison passed`，
   `malformed=0`，loss 仍按最新值覆盖统计。
8. 通知窗口实测 daemon CPU 约 1.6%。固定 200µs 窗口会降低单订阅者的
   最新值交付频率（200kpps 下约 52kpps），这是 v0.1.9 adaptive / immediate
   模式要解决的中间态，不是发布路径回退。

## v0.1.8 开发验证（2026-12-03）

1. 严格 Debug 构建：`-Wall -Wextra -Wpedantic -Werror`，0 warning；
   产物为 `libplexus.so.0.1.8`。
2. `sh script/run_demo.sh`：两个 topic 均通过。
3. `plx_pub` 删除 `flock(LOCK_SH)` / `flock(LOCK_UN)`；发布路径只做
   `write_pos` 预留、slot 写入、`wake_seq` 递增和 `dirty` 置位。
4. 发布路径不再遍历订阅者、不调用 futex；订阅注册/退订仍保留 arena 独占锁。
5. `run_topology.sh` 4W4S × 1Mpps × 3s：4 个订阅者均 `duplicates=0`、
   `ooo=0`，`consistency: pass`；发布聚合约 2.32Mpps。
6. `run_topology.sh` 1W16S × 200kpps：全部订阅者 `done=1 valid=1`、
   `duplicates=0`，`completeness: pass`。
7. `run_perf.sh` 2 topic × 20kpps 冒烟：`perf comparison passed`。
8. 发布路径的系统调用数通过代码路径审计确认：无 `flock`、`futex`、
   `shm_open`、`mmap` 或其他显式系统调用。

## v0.1.9 开发验证（2026-12-03）

1. 严格 Debug 构建：`-Wall -Wextra -Wpedantic -Werror`，0 warning；
   产物为 `libplexus.so.0.1.9`，共享内存协议版本为 v6。
2. `sh script/run_demo.sh`：两个 topic 均通过，覆盖 `futex_waitv` 双 topic 等待。
3. daemon 支持 `PLXD_NOTIFY_MODE=adaptive|immediate|spin|timed` 和
   `PLXD_NOTIFY_INTERVAL_US`；默认 adaptive + 200µs，低 fanout（≤32 waiters）
   缩短为 50µs。
4. `plx_topic_stats` 统计验证：100 次发布在 1 个扫描窗口内合并为
   `notifications=1`、`wakes=1`，订阅者收到最新值 1 条。
5. `run_topology.sh` 1 writer × 16 topics × 1 subscriber × 200kpps：
   订阅者约 2.07Mpps，`duplicates=0`、`ooo=0`，`consistency: pass`。
6. `run_topology.sh` 4W4S × 1Mpps × 3s：4 个订阅者均 `duplicates=0`、
   `ooo=0`，发布聚合约 2.20Mpps，`consistency: pass`。
7. `run_topology.sh` 1W16S × 200kpps：全部订阅者 `done=1 valid=1`、
   `duplicates=0`，`completeness: pass`。
8. `run_perf.sh` 2 topic × 20kpps 冒烟：`perf comparison passed`。
9. adaptive / immediate / timed / spin 四种模式均通过冒烟；spin 模式以
   daemon 常驻 CPU 换取最低通知延迟。

## v0.1.10 开发验证（2026-12-03）

1. 严格 Debug 构建：`-Wall -Wextra -Wpedantic -Werror`，0 warning；
   产物为 `libplexus.so.0.1.10`，共享内存协议版本为 v6。
2. `sh script/run_demo.sh`：两个 topic 均通过。
3. daemon 控制连接上限提升到 256；150 个订阅进程均可注册和接收。
4. `run_topology.sh` 1 writer × 16 topics × 150 subscribers × 60kpps/topic：
   `published_pps=959865.9`（目标 960k）、150 行 `SUBSCRIBER` 全部
   `done=1 valid=1`、`duplicates=0`，`completeness: pass`、`consistency: pass`。
5. 同口径 subscribers=50 / 100 / 150：目标 960kpps 时实际 959974 / 960023 /
   959866，说明 writer pps 不随订阅者数量坍塌。
6. 4 writers × 16 topics × 150 subscribers × 25kpps/topic：
   `published_pps=1595206.6`（目标 1.6M）、`duplicates=0`、
   `completeness: pass`、`consistency: pass`。
7. 4W4S × 1Mpps × 3s：4 个 writer 均约 1.0Mpps、CPU 36%–41%，
   `published_pps=3999856.5`、`duplicates=0`。
8. v0.1.5 基线同机对比：4W4S × 1Mpps 时 4 个 writer 各约 0.577Mpps、
   CPU 96%–97%，聚合 2.305Mpps；v0.1.10 达到 4.0Mpps 且 writer CPU
   降到约 36%–41%。
9. 1W × 16T × 16S × 10kpps/topic 对比：v0.1.5 writer CPU 63.7%，
   v0.1.10 降到 9.7%，两者均达到 160kpps。
10. payload / topic / writer 矩阵：1W1T×16S 的 256B / 1KB / 4KB，
    4W4T×16S 1KB，4W16T×16S 4KB，全部 `duplicates=0`、`consistency: pass`。
11. `plx_topic_stats`：100 次发布合并为 `notifications=1`、`wakes=1`；
    adaptive / immediate / spin / timed 四种通知模式均通过冒烟。

## v0.2.0 发布（2026-12-03）

v0.2.0 与 v0.1.10 的功能与验收结果一致，仅将库版本、文档基线和发布标识
统一到 v0.2.0。共享内存协议仍为 v6；升级必须同时重启 daemon 和客户端。

v0.2.0 压力测试覆盖 8 核矩阵、2 核矩阵、单核 TX/RX/TX+RX 上限和
A/B 互相回调 ping-pong；数据、口径与损耗估算见
[压力测试报告](stress-v0.2.0.md)。所有有效矩阵用例 `duplicates=0`。
