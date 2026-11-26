# 验证记录

## 代码与环境

- 验证对象：`epoll` 分支，仅保留 AF_UNIX 数据报 + epoll 后端与 `perf/` 压测工具；
  共享内存后端、`plexusd`、io_uring 已从本分支移除。
- 环境：Linux `6.8.0-111-generic`，16 vCPU，GCC 15.2.0，x86_64；
  验证日期 2026-11-26（容器内 `taskset` 限定 CPU 做压测）。
- 说明：以下命令都在工作区根目录执行，`build/` 与 `perf/build/` 不作为提交内容。

## 构建与 demo

```sh
make clean && make debug CC=gcc \
  CFLAGS='-std=c11 -O0 -g3 -Wall -Wextra -Wpedantic -Werror -fPIC -pthread' \
  LDFLAGS='-Wl,--fatal-warnings'
sh script/run_demo.sh
```

构建结果：`0 warning`，生成 `build/lib/libplexus.so.0.0.0`（及 `.so.0`、`.so` 两个
符号链接）、`build/bin/procTX`、`build/bin/procRX`，没有 `plexusd`。
demo 输出：

```text
procRX: subscribed to demo.basic
procRX: topic=demo.basic, received=5 bytes, valid=yes
procTX: topic=demo.basic, published=5 bytes
Plexus demo passed.
```

release 构建：

```sh
make clean && make release
```

结果：`Release artifacts: build/lib build/bin`，`build/bin` 下没有 demo 可执行文件，
符合"release 只出库"的设计。

## perf 冒烟

### run_perf.sh

```sh
make -C perf clean && make -C perf CC=gcc \
  CFLAGS='-std=c11 -O2 -Wall -Wextra -Wpedantic -Werror -fPIC -pthread'
sh perf/script/run_perf.sh --no-build --topics-per-group 2 \
  --rate 20000 --size 256 --duration 1 --repeat 1 --warmup-ms 100
```

结果：2 个 topic 各 20,000 pps，合计 40,000 包，`loss=0`、`seq_gaps=0`、
`malformed=0`，`aggregate_rx_pps=39985.5`，p50=2 µs / p95=4 µs / p99=12 µs /
max=120 µs，末行 `perf comparison passed (1 round(s))`。

### run_topology.sh

```sh
sh perf/script/run_topology.sh --no-build --cpus 0 --writers 1 \
  --subscribers 1 --topics 1 --rate 5000 --size 256 --duration 1 \
  --warmup-ms 100 --repeat 1
```

结果：writer 5,000 包 / pps 4,998.5，subscriber 5,000 包 pps 5,000.4、
`duplicates=0 gaps=0`、p99=95 µs，`completeness: pass`、`consistency: pass`，
末行 `perf-topology passed (1 round(s))`。

## 已验证范围

- 编译（`-Werror` + `-Wl,--fatal-warnings`）与 release 构建；
- `script/run_demo.sh` 单发布者/单订阅者收发；
- `run_perf.sh` 多 topic 单组压测与 CSV 输出；
- `run_topology.sh` 单写者/单订阅者拓扑与完整性、一致性校验。

## 未覆盖范围

本验证覆盖编译、demo 和短时压测，不覆盖多进程长时间并发、异常退出后的端点清理、
恶意客户端、socket/文件系统故障注入或生产容量验收；这些以
[`doc/known-limitations.md`](known-limitations.md) 为准。

拓扑层面的完整性能数据（T1 单流、T2 单 topic 多订阅者、T3 多写者多订阅者）
见 [`doc/perf-topology-report.md`](perf-topology-report.md)。那份数据的原始测量
在 `share-memory` 分支上完成，本分支只保留 epoll 部分并注明来源；
本文只记录本分支自己实测的短时冒烟结果。
