# v0.32.0 检查入口

保留原工作流触发条件。手动触发或提交信息第二行起有独立的 `action: debug` 行时，执行以下检查。

1. 分别构建 Debug 和 Release，检查版本化库、SONAME 链接、daemon 和三个演示程序，运行本机 demo 并构建 perf。
2. `python3 tests/encoding.py` 检查源码、配置、脚本和文档的 UTF-8 无 BOM 与 LF。
3. `sh tests/run_regress.sh` 运行 34 项检查，含微型状态崩溃回收、分段订阅和 64 节点模拟转发。`regress_loop` 覆盖无 daemon 的定时任务、回调自发自收、批次中止与恢复、持续消息下的定时器、首次写入档位和多发布者。新增的 `regress_baseline` 用 100000 轮单进程 256 B 发布与快照检查版本、数据、吞吐、延迟和内存。宽松的 CI 下限为 100000 对每秒，p99 上限 10 µs，初始 arena 实占上限 128 KiB，进程 PSS 增量小于 4 MiB。用于发现明显退化。
4. `python3 tests/cluster.py` 在本机和回环地址上测试 `--config` 的网络开关、设备地址校验、配额覆盖、配置错误、动态路由、64 个满帧路由轮转、滞后轮询、连续 10000 次写入无重复登记、通配订阅、193 个匹配项、配额回滚、跨节点多源和双方上线次序、进程重启、空订阅写入共享内存、登记回执丢失、延迟旧命令隔离、SET 的非阻塞提交、写前等待、竞争发布者、逐订阅回执、跨机接管、断链、队满、重复包与旧回执，以及错误版本与错误会话、断链重连、三节点授权撤销与恢复、故障注入、两机示例、准入、订阅、恢复、大对象及 1537 个 topic 的扩容。脚本需要 Linux /proc、/dev/shm 和 Python 3。
5. `python3 tests/flow.py` 运行聚合抓包、切换、纯中继启动、独立确认、自适应限频、优先级、最大年龄和跨周期聚合用例。
6. 严格原子拷贝及 ASan/UBSan 构建的 daemon 单独执行 `tests/cluster.py --review`、`tests/mesh.py`、`tests/capacity.py` 与 `tests/demand.py`。
7. DPDK 在具备开发环境的机器上单独运行 `make dpdk` 和 `PLX_BUILD=build-dpdk python3 tests/cluster.py --memif`。不把未运行的硬件测试计为通过。

`python3 tests/scale.py` 检查普通规格一万项、小规格两万项、另两万个 4 B 定长状态、页内复用与崩溃重建、混合 SET/PUB 及配额回滚。

`python3 tests/demand.py` 验证自动创建后的首条 PUB 和多目标 SET、延迟绑定、双向多目标 SET、单目标回执丢失、应用重启、1 万源选择性导入、批处理、节点兴趣去重、按链路装包、重叠通配订阅和断链重连。

`PLX_BUILD=release-build python3 tests/memory.py` 用两个独立 C 客户端测量 2 万个 4 B 定长状态的三进程 PSS 增量，验证先发布、先订阅和 SET。

`python3 tests/fabric.py` 用 11 个 daemon 检查多跳混合负载。完整 56 节点实验按[复验步骤](scale.md)单独运行。

`python3 tests/capacity.py` 验证 255 条反序路由、四页回执、动态路由回收、延迟帧和同名重建。

`python3 tests/mesh.py` 独立检查链路状态通告、路径变化、断链与恢复、对等入网与分区合并。网络命名空间和 netem 的[独立实验](mesh-lab.md)按需在本地运行。

工作流文件位于 [debug.yml](../.github/workflows/debug.yml)。本地统一入口为 `make check`。实际执行结果见 [验证记录](verification.md)。下方保留原先规划的更细验收矩阵。

---

<details>
<summary>历史归档 · v0.3.1 / v14（旧版行为和命令）</summary>

# Plexus CI 验收清单

创建日期：2026-12-01
适用版本：v0.3.1（协议 v14）
状态：待接入正式 CI

## 1. 目的与范围

本文承接原 `test/shm_topic_growth.c` 的考察点。该独立测试程序及其驱动脚本
`script/test_shm_topic_growth.sh` 已在 v0.1.0 发布后从仓库移除，后续正式 CI
应以本文为验收依据重新实现等价覆盖。

本清单重点覆盖：

- 共享内存数据面的基础构建与 demo；
- daemon 全局 topic 记录、哈希索引扩容边界；
- topic 初始化 API 的幂等与大小冲突语义；
- 扩容边界上的真实发布、订阅、轮询和 payload 校验；
- perf 冒烟及 perf 不能替代的功能回归边界。

不覆盖：

- daemon 崩溃恢复、异常客户端回收；
- 多进程长时间并发和故障注入；
- 生产容量与性能验收；
- 跨节点传输。

这些边界仍以 [known-limitations.md](known-limitations.md) 为准。

## 2. 当前 CI 基线

现有 `.github/workflows/debug.yml` 在 commit message 第二行起存在独立行
`action: debug`（或手动触发）时执行：

1. 严格 Debug 构建并校验产物；
2. 运行 `script/run_demo.sh`；
3. 构建 perf 工具并校验产物。

以下功能回归项尚未接入当前 CI，正式补齐后应作为发布门槛。仓库另有 `tests/run_regress.sh`（27 项检查，含 150 个独立进程的扇出与断连回收），当前同样未接入该 workflow。

## 3. 必测项

### CI-BUILD-01：严格构建

- **目的**：确认公共库、daemon 和 demo 在严格告警下可构建。
- **命令**：

  ```sh
  make clean
  make debug CC=gcc \
    CFLAGS='-std=c11 -O0 -g3 -Wall -Wextra -Wpedantic -Werror -fPIC -pthread' \
    LDFLAGS='-Wl,--fatal-warnings'
  ```

- **通过标准**：
  - 退出码为 0；
  - 无 warning；
  - 存在 `build/lib/libplexus.so.0.3.1`、`libplexus.so.0`、`libplexus.so`；
  - 存在 `build/bin/plexusd`、`build/bin/procTX`、`build/bin/procRX`。

### CI-DEMO-01：基础收发 demo

- **目的**：确认 daemon、RX、TX 的基本协作路径。
- **命令**：

  ```sh
  sh script/run_demo.sh
  ```

- **通过标准**：
  - 脚本退出码为 0；
  - 输出 `Plexus demo passed.`；
  - RX 收到 `demo.basic` 和 `demo.second`，长度均为 5；
  - `demo.basic` 内容为 `hello`，`demo.second` 内容为 `world`。

### CI-GROWTH-01 至 CI-GROWTH-04：topic 扩容与初始化语义

四个用例使用相同的步骤，根据 topic 数量选择发布进程数：

| 用例 | topic 数 | 考察边界 |
| --- | ---: | --- |
| CI-GROWTH-01 | 257 | 超过旧的全局 256 topic 限制 |
| CI-GROWTH-02 | 769 | 首次触发 daemon 哈希索引 75% 负载重建 |
| CI-GROWTH-03 | 1025 | 触发 topic 记录数组从初始 1024 扩容 |
| CI-GROWTH-04 | 1537 | 第二次触发哈希索引 75% 负载重建 |

#### 前置条件

- 每个用例启动一个全新的 `plexusd`，不得复用上一用例的 arena；
- topic 扩容用例必须串行执行，因为 `plexusd` 是单例；
- 测试 topic 名称必须唯一，建议使用 `growth/%04zu` 形式；
- 最小 topic 区域由共享内存布局推导，不得写死旧协议常量：

  ```c
  #define TEST_TOPIC_SIZE \
      ((size_t)(sizeof(plx_shm_ring_t) + \
                ((size_t)PLX_SHM_SLOT_COUNT * sizeof(plx_shm_slot_t))))
  ```

- 用于验证大小冲突的区域必须严格大于最小区域，建议 `TEST_TOPIC_SIZE + 4096`。

#### 执行步骤

1. 启动 `plexusd`，等待日志出现 `arena ready`，超时则失败。
2. 创建一个或多个发布进程，每个进程只有一个上下文、最多注册 1024 个 topic；1025 和 1537 两组至少需要两个发布进程。
3. 将 `N` 个 topic 分配给这些发布进程，依次初始化，每次 `plx_topic_init` 都必须返回 `PLX_OK`。保持所有发布上下文存活，否则断连后 topic 可能被回收，无法触发目标扩容条件。
4. 选取首、中、尾三个 topic：
   - 使用相同 `max_size` 重复初始化，必须返回 `PLX_OK`；
   - 使用不同的、更大的 `max_size` 初始化，必须返回 `PLX_ERR_INVAL`。
5. 对首、中、尾三个 topic 分别执行真实收发：
   - 创建订阅上下文并初始化同一 topic，大小与发布端一致；
   - `plx_subscribe` 必须成功并返回正订阅 ID；
   - 由该 topic 的发布进程发布固定 payload `growth-ok`；
   - `plx_poll(..., 100)` 必须返回 `1`；
   - 回调中的 topic、长度和 payload 必须完全匹配；
   - `plx_unsubscribe` 必须返回 `PLX_OK`；
   - 关闭订阅上下文。
6. 关闭所有发布上下文并停止 daemon。
7. 失败时保留 daemon 日志和测试日志，并以非 0 退出。

#### 通过标准

- 四个规模全部通过；
- 所有 `plx_topic_init`、`plx_pub`、`plx_poll`、`plx_unsubscribe` 返回值符合预期；
- 大小冲突用例严格返回 `PLX_ERR_INVAL`，不得接受或返回其他错误码；
- 首、中、尾 topic 均完成一次真实收发；
- 任一用例失败时 CI 整体失败。

### CI-PERF-01：perf 冒烟

> v0.1.5 起 perf 工具已适配最新值语义：`loss` / `gaps` 表示被覆盖的中间消息，
> 不作为失败条件；完整性只要求 END、无畸形帧，一致性只要求无重复投递。

- **目的**：确认压测工具仍可构建并完成基本端到端收发。
- **建议命令**：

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

- **通过标准**：
  - 两条脚本均退出码为 0；
  - `tx_pub_errors=0`、`malformed=0`；
  - `loss` / `seq_gaps` 只作覆盖统计，不作为失败条件；
  - topology 用例 `completeness: pass`、`consistency: pass`（END 正常、无畸形、无重复）。

## 4. perf 不能替代功能回归

`perf` 可以通过多进程组把全局 topic 数推过 1537，例如：

```sh
sh perf/script/run_perf.sh --no-build \
  --groups 2 --topics-per-group 769 \
  --rate 1 --size 32 --duration 2 --repeat 1 --warmup-ms 0
```

该配置会创建 1538 个唯一 topic，并实际验证收发，可以覆盖 topic 记录数组和哈希索引的
大规模扩容路径。但 `perf` **不能**替代本清单中的完整功能回归：

| 考察点 | perf 是否能覆盖 | 说明 |
| --- | --- | --- |
| 超过 256 / 1024 / 1536 topic 的扩容 | 可以 | 多组 `--topics-per-group` 可跨过边界 |
| 扩容后真实 pub/sub/poll | 可以 | perf 对所有 topic 做端到端校验 |
| 同上下文重复 init 相同大小成功 | 不能 | perf 每个上下文只初始化一次 |
| 重复 init 不同大小返回 `PLX_ERR_INVAL` | 不能 | perf 没有负向用例和错误码断言 |
| 最小区域、固定 4 槽 SeqLock 边界 | 部分可以 | 需显式传 `--topic-size 17088`（或页对齐 `20480`），默认不是该值 |
| 跨进程重复 init 同一 topic | 实际经过 | TX/RX 会分别 init 同名 topic，但不是专门断言 |

因此正式 CI 必须保留独立的功能回归用例，不能仅以 perf 结果作为 API 契约验收。

## 5. CI 实现约束

1. **daemon 隔离**：每个扩容用例使用独立的 daemon 进程、arena、socket 和锁文件；
2. **串行执行**：topic 扩容用例不得并行，避免单例 daemon 冲突；
3. **清理兜底**：使用 `trap` 在成功、失败和中断时停止 daemon；
4. **超时控制**：等待 `arena ready`、`plx_poll` 和整个用例都必须有明确超时；
5. **精确断言**：不要只判断“返回负数”，要判断具体错误码，例如大小冲突必须是
   `PLX_ERR_INVAL`；
6. **日志保留**：失败时保存 daemon 日志、测试输出和 topic 数量；
7. **协议同步**：最小区域必须由 `src/lib/shm_protocol.h` 推导；协议版本变化时同步复核
   本清单中的边界值；
8. **不依赖内部实现测试**：优先通过公共 API 验证行为；只有最小区域推导允许引用
   `shm_protocol.h` 的布局常量。

## 6. 验收门槛

正式 CI 建立后，满足以下条件才视为通过：

- CI-BUILD-01、CI-DEMO-01、CI-GROWTH-01 至 04、CI-PERF-01 全部通过；
- 任一用例失败时构建整体失败，不得跳过或仅告警；
- 失败日志可从 CI 产物中获取；
- 新增或修改共享内存协议时，同步更新本清单的边界值和最小区域计算方式。

## 7. 后续工作

1. 在根构建中增加 `make test` 或等价目标，避免 CI 直接拼接编译命令；
2. 将 topic 扩容功能回归接入 `.github/workflows/debug.yml`；
3. 将最小区域和索引边界常量集中到测试辅助头文件，减少多处硬编码；
4. 视需要新增未初始化 topic、无可覆盖槽位（`PLX_ERR_BUSY`）、控制面失效（`PLX_ERR_PROTO`）等负向用例；
5. 正式 CI 稳定后，再评估是否把 perf 大规模 topic 场景纳入常规门槛。

## 8. 历史说明

原 `test/shm_topic_growth.c` 在 v0.1.0 发布时覆盖了 257/769/1025/1537 四个规模，
实际输出为：

```text
N=257 init=ok repeat=ok diff_size=ok pubsub=3
N=769 init=ok repeat=ok diff_size=ok pubsub=3
N=1025 init=ok repeat=ok diff_size=ok pubsub=3
N=1537 init=ok repeat=ok diff_size=ok pubsub=3
shared-memory topic growth tests passed.
```

对应实际验证记录见 [verification.md](verification.md)。原测试移除后，上述考察点以本清单
为唯一依据，直到正式 CI 用例补齐。

</details>
