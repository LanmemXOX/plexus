# 验证记录

## 代码与环境

- 验证对象：`share-memory` 分支的 v3 共享内存协议代码（协议版本 `PLX_SHM_PROTOCOL_VERSION = 3`）；本记录之后的提交只调整测试常量、perf 工具与文档，不修改库代码与协议。
- 环境：Linux `6.8.0-111-generic`，16 vCPU，GCC 15.2.0，x86_64；验证日期 2026-11-24。
- 说明：以下命令都在工作区根目录执行，`build/` 不作为提交内容。

## 两后端构建与 demo

### epoll

```sh
make clean && make debug CC=gcc \
  CFLAGS='-std=c11 -O0 -g3 -Wall -Wextra -Wpedantic -Werror -fPIC -pthread' \
  LDFLAGS='-Wl,--fatal-warnings'
sh script/run_demo.sh
```

构建结果：`0 warning`，生成 `build/lib`、`build/bin`。demo 输出：

```text
procRX: subscribed to demo.basic
procRX: topic=demo.basic, received=5 bytes, valid=yes
procTX: topic=demo.basic, published=5 bytes
Plexus demo passed.
```

### shared memory

```sh
make clean && make debug CC=gcc \
  CPPFLAGS='-DPLX_BACKEND=PLX_BACKEND_IO_URING' \
  CFLAGS='-std=c11 -O0 -g3 -Wall -Wextra -Wpedantic -Werror -fPIC -pthread' \
  LDFLAGS='-Wl,--fatal-warnings'
sh script/run_demo.sh
```

构建结果：`0 warning`。demo 输出与上一节相同，最后一行同样为 `Plexus demo passed.`；脚本提示不再声称“shared-memory demo”，因此两种后端都能使用同一提示。

## topic 扩容测试

```sh
script/test_shm_topic_growth.sh
```

脚本构建 shared memory 后端，并为每个边界值启动独立的 `plexusd`，运行 `test/shm_topic_growth.c`。测试使用的单 topic 区域大小不再写死常量，而是由 `src/lib/shm_protocol.h` 的布局在编译期算出：

```c
#define TEST_TOPIC_SIZE \
    ((size_t)(sizeof(plx_shm_ring_t) + \
              ((size_t)PLX_SHM_MIN_SLOTS * sizeof(plx_shm_slot_t))))
```

v3 布局下 `sizeof(plx_shm_ring_t)` 为 4288 B、`sizeof(plx_shm_slot_t)` 为 4112 B、`PLX_SHM_MIN_SLOTS` 为 2，因此最小区域为 12512 B。实际输出：

```text
N=257 init=ok repeat=ok diff_size=ok pubsub=3
N=769 init=ok repeat=ok diff_size=ok pubsub=3
N=1025 init=ok repeat=ok diff_size=ok pubsub=3
N=1537 init=ok repeat=ok diff_size=ok pubsub=3
shared-memory topic growth tests passed.
```

覆盖内容：

- `257` 和 `769`：验证解除全局 256 topic 限制后，超过旧上限仍能初始化并收发。
- `1025`：跨越初始 1024 条记录/索引容量，触发动态记录数组和哈希索引扩容。
- `1537`：跨越索引 75% 负载阈值，触发第二次哈希索引重建。
- 每个规模都初始化全部 topic，并对首、中、尾 topic 重复 init（相同大小成功）、使用不同 `max_size`（必须返回 `PLX_ERR_INVAL`），再执行一次真实 `plx_pub`/`plx_subscribe`/`plx_poll`。
- 原始日志由脚本写入 `build/test-logs/test-<N>.log` 和 `build/test-logs/plexusd-<N>.log`；`build/` 已在 `.gitignore` 中，不作为提交内容。

## 未覆盖范围

本验证覆盖编译、demo、动态 topic 扩容和基本收发，不覆盖多进程长时间并发、异常退出/崩溃恢复、恶意客户端、`mmap/flock` 故障注入或生产容量验收；这些仍以 `doc/known-limitations.md` 为准。

## v3 优化后的补充回归（已完成）

本次共享协议升级为 v3，必须重启 daemon 和全部客户端。以下项目已在 2026-11-24 的 16 vCPU Linux 容器（Ubuntu 6.8、GCC 15.2）上实际执行（第 1–5 项在同一天的头一轮 v3 验证中执行，第 6–7 项在本轮执行；两轮均针对同一份 v3 协议代码，其后的提交只调整测试常量、perf 与文档，不改库代码），探针程序临时编译于 `/tmp`，不进入仓库：

1. **运行态不唤醒**：用 `LD_PRELOAD` 拦截 `syscall` 统计 `SYS_futex`。订阅者持续消费时只出现 `FUTEX_WAIT=1`、发布者 `FUTEX_WAKE=0`；订阅者阻塞在 `plx_poll(5000)` 后 1 s 发布，实测 `waited_ms=1041 count=1`、发布侧 `FUTEX_WAKE=1`；`plx_poll(-1)` 无限等待 800 ms 后发布，`waited_ms=829 count=1`、`FUTEX_WAKE=1`。说明 `waiting` 条件唤醒真实生效且不产生空唤醒。
2. **等待/超时边界**：`plx_poll(200)` 无消息时返回 0、耗时 201 ms；`plx_poll(0)` 立即返回 0、耗时 0 ms；发布与 poll 交替 2000 轮为 `hit=2000 timeout=0 miss=0`。
3. **零长度与最大 payload**：`len=0` → `poll=1 len=0`；`len=4096` → `poll=1 len=4096 last=0x5A`；`len=4097` → `-1`（`PLX_ERR_INVAL`）。
4. **单订阅者背压**：65536 B 区域得到 14 个槽，第 15 次发布开始返回 `PLX_ERR_AGAIN`（-11），`drained count=14` 后可继续发布；同一上下文重复订阅返回 -1，第 17 个订阅者返回 -11（16 槽上限）。
5. **多线程收发**：单线程发布 + 主线程 poll 共 20000 包，`recv=20000 pub_ok=20000 again=184 err=0`。
6. **基准冒烟**（`perf/` 未跟踪，见该目录 README）：`--backend shm` 下 1 组 × 16 topic、100k pps、256 B、2 s → 3,200,000 包，逐进程 `tx_pps=1,599,788.8`，`loss=0`、`tx_pub_errors=0`、`seq_gaps=0`、`malformed=0`，p99 = 0 µs、max 257.7 µs；4 组 × 16 topic、50k pps、256 B、3 s → 9,600,000 包，四组 `tx_pps` 合计 2,281,332（568,463–576,579/组），指标同样全部为 0，p99 = 3 µs、max 264.9 µs。两条均为 `perf comparison passed`。
7. **topic 区域下限**：`perfTX --print-topic-size-min` 输出 `12512`；`--topic-size 12288` 被脚本拒绝（`perf: --topic-size must be 12512..1073741824`，exit 2），`--topic-size 12512` 正常跑完 2000 包、`loss=0`。同一 daemon 上用探针确认 `plx_topic_init` 的边界：`12511 → -1`、`12512 → 0`、`16384 → 0`，说明下限正好等于 `sizeof(plx_shm_ring_t) + 2 × sizeof(plx_shm_slot_t)`，没有放宽校验。

未覆盖：多发布者同时写入同一 topic 的交错顺序、发布者被暂停时的队首阻塞、以及跨版本（v2 与 v3）的基准对照，均未在本轮执行。
