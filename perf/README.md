<!--
创建日期: 2026-11-10
功能: 说明 perfTX/perfRX 延迟与吞吐对比 demo 的目录、参数、协议和指标。
历史:
  2026-11-10 新增 perf demo 设计说明与使用文档。
  2026-11-11 补充 io_uring 后端切换方式，修正延迟口径中的唤醒描述。
  2026-11-11 新增多 topic 与多进程组说明；补充混合等待、批量取包、
             端点缓存分槽三项修复和修复前后尾延迟对比数据。
  2026-11-12 放宽上限到每进程 16 topic、32 组进程；新增 1~16 topic ×
             16~32 组并发压测矩阵、拐点分析与饱和场景自旋窗口结论；
             把 max 延迟尖峰改写为容器环境的已知限制。
  2026-11-12 修复 perf_wait_until_ns 对已过期目标仍休眠的缺陷，32 组 ×
             16 topic 在 --spin-us 0 下通过；重跑并发矩阵并更新延迟数据。
  2026-11-12 上限从 16 topic 放宽到 256；新增单进程 topic 数与进程数的
             吞吐扩展性数据，确认 16 vCPU 上聚合天花板约 1.5–1.6 M pps。
  2026-11-16 适配 shared memory 后端：新增 --backend/--topic-size，构建
             plexusd 并由脚本托管，补充两后端性能对比；随后 daemon 改为动态
             topic 记录与哈希索引，解除全局 256 topic 上限，每进程上限提到
             1024，并验证到 32768 topic 的内存基线。
  2026-11-25 测量稳定性改造：统一 end_ns、预热帧、--repeat/--csv、环境指纹、
             共享直方图与 --rx-idle-mode，并修正 cpu_pct 分母。
  2026-11-25 拓扑能力扩展：新增 --cpus/--writers/--subscribers/--pin，
             报文版本升到 2（reserved 改作 writer_id），perfRX 按写者分桶
             统计序号，新增 run_topology.sh 与拓扑 CSV。
  2026-11-25 统计口径修订：新增 duplicates 计数（out_of_order 保留兼容），
             校验拆成"完整性"与"一致性"两条独立结论。
  2026-11-26 本分支只保留共享内存后端：删除 --backend 开关与 epoll 构建分支，
             daemon 由脚本无条件托管，CSV 去掉 backend 列（16/24 列）；
  2026-12-04 支持不限速 --rate、--subscribers 0（只测发布端）和
             --daemon-cpu；补充 v0.2.0 单核上限与 ping-pong 测试口径。
             历史上以 epoll 后端测得的并发矩阵与本工具文档中的两后端对比已删除，
             需要时见 epoll 分支的同名文档。
  2026-12-09 新增 run_baseline.sh：固定 8 核/2 核场景，输出 summary.tsv
             和 environment.txt，作为 v0.3.0 开发期基线。
  2026-12-09 perfRX 输出 TOPIC_STATS；daemon 增加周期 stats 和
             PLXD_NOTIFY_DEBUG 逐次 wake 日志。
-->

# perf 多 topic / 多进程组压测工具

本目录是一组独立的 Plexus 本机收发性能工具：`perfTX` 按目标包速和包长发包，
`perfRX` 统计单向延迟分布与接收吞吐，启动脚本汇总两端指标并打印对比表。
它使用 `doc/api-usage.md` 中的 `plx_open`、`plx_topic_init`、`plx_pub`、
`plx_subscribe`、`plx_poll`、`plx_unsubscribe`、`plx_close`，不修改现有
`demo/procTX` 和 `demo/procRX`，也不修改根 `Makefile`。库只有共享内存后端，
因此压测必须先运行 `plexusd`，脚本会自动完成 daemon 的启动和清理。

> **最新值语义**：发布不因订阅者慢而阻塞，订阅者可能跳过中间消息。
> v0.1.5 起 perf 工具已适配：`loss` / `gaps` 只表示被覆盖的中间消息，
> 不作为失败条件；完整性只要求 END 和无畸形帧，一致性只要求无重复投递。
> 协议 v11 起 `plx_pub` 只在“没有可覆盖的槽”（其余槽被暂停/未回收写者独占，
> 或只剩最后一个已提交样本）时返回 `PLX_ERR_BUSY`，正常负载下 `pub_errors` 预期为 0。

## 目录结构

```text
perf/
├── Makefile                 # 构建私有 libplexus.so、perfTX、perfRX、plexusd
├── README.md                # 本说明
├── include/
│   └── perf_common.h        # 参数、topic 列表、报文头、计时接口和常量
├── common/
│   └── perf_common.c        # 参数解析、topic 切分、混合等待与绝对计时
├── perfTX/
│   └── main.c               # 发送端：多 topic 调度、限速、结束帧、吞吐统计
├── perfRX/
│   └── main.c               # 接收端：多上下文轮询；>16 topic 共享直方图
└── script/
    ├── run_perf.sh          # 起多组 RX/TX 进程、等待就绪、汇总对比表
    └── run_topology.sh      # 按核数/写者数/订阅者数拉起拓扑并聚合
```

构建产物放在 `perf/build/`，由根目录 `.gitignore` 的 `build/` 规则忽略。
`perf/Makefile` 同时编译 daemon 源码 `../src/daemon/main.c`，与共享库使用同一套
`plexusd` 控制协议；`perf/` 不修改根 `Makefile`，现有 `make debug`、
`script/run_demo.sh` 和 `demo/procTX`、`demo/procRX` 的行为保持不变。

## 多 topic 的实现方式

v0.1.5 起 perf 工具已适配单上下文：

- `perfTX`：`--topics a,b,c` 只打开一个 `plx_ctx_t`，所有 topic 共享同一条
  控制连接；每个 topic 仍保留自己的序号 `seq` 和下一发送时刻，按“最早到期优先”
  合并调度。
- `perfRX`：只打开一个上下文，用多次 `plx_subscribe` 注册全部 topic；
  `plx_poll(ctx, 0)` 一次分派所有订阅。单进程 topic 数 ≤16 时保留逐 topic
  延迟直方图，>16 时改用进程级共享直方图以限制内存。
- 每进程 topic 数由 `PERF_TOPICS_MAX`（1024）约束，进程组数由脚本的
  `--groups`（32）约束；全局 topic 数只受 1 GiB arena 和系统内存约束
  （见「shared memory 的 topic 数量与内存」）。真正卡住吞吐的是
  "每进程 topic 数"：单进程 topic 越多，调度开销越大。

`--rate` 是**每个 topic** 的目标速率，因此 `--topics a,b,c --rate 1000` 的
总目标速率是 3000 pps；TX 汇总行的 `target_total_pps` 给出该总目标值。

## 参数约定

| 参数 | 默认值 | 范围 | 含义 |
| --- | --- | --- | --- |
| `--topic` | `perf.demo` | 1..64 字节 | 单 topic，等价 `--topics` 只给一个 |
| `--topics` | `perf.demo` | 1..1024 个、逗号分隔、互不重复 | 单进程收发的 topic 列表 |
| `--groups` | `1` | 1..32 | 并发 TX/RX 进程组数 |
| `--topics-per-group` | `1` | 1..1024 | 每组使用的 topic 数 |
| `--rate` | `1000` | 1..4,000,000,000 pps | **每 topic** 目标发包速率；`>=1,000,000,000` 视为不限速 |
| `--size` | `256` | 32..4096 字节 | 包含 32 字节报文头的 payload 总长度 |
| `--duration` | `5` | 1..3600 秒 | TX 发送数据帧的时长 |
| `--timeout-ms` | `duration*1000+5000` | 1000..3,600,000 | RX 等待结束帧的上限 |
| `--spin-us` | 自动标定 | 0..5000 | TX 每次等待末尾的自旋窗口；0 表示纯睡眠，见下节 |
| `--topic-size` | `65536`（拓扑脚本自动放大） | 最小布局下限..1073741824 | 每 topic 的 ring 区域大小 |
| `--warmup-ms` | `200` | 0..60000 | 正式计时前先发一段预热帧，不计入任何统计 |
| `--rx-idle-mode` | `block` | `block` / `spin` | RX 空闲策略；`spin` 常驻吃满一核以换取更低延迟 |
| `--again-mode` | `stall` | `stall` / `drop` | `stall` 等到成功并统计等待；`drop` 重试 1 s 后放弃（产生真实序号空洞，不可用于吞吐结论） |
| `--repeat` | `3` | 1..50 | 独立采样轮数；汇总表给出中位数与极差 |
| `--csv` | 无 | 文件路径 | 每轮一行的机器可读结果 |
| `--cpus` | 进程可用集合 | 如 `0`、`0,1`、`0-3` | 拓扑可用的 CPU 列表（`run_topology.sh` 使用） |
| `--writers` | `1` | 1..16 | 发布者进程数；每个写者有自己的 `writer_id` |
| `--subscribers` | `1` | 0..256（`PERF_SUBSCRIBERS_MAX`） | 订阅者进程数；`0` 表示只测发布端；协议 v12 起单 topic 不再需要按 topic 分片 |
| `--pin` | `round-robin` | `round-robin` / `none` | 进程按 CPU 列表轮转绑定，并打印 pid→cpu 映射 |
| `--writer-id` | `0` | 0..15 | 单进程直接指定写者编号（`run_topology.sh` 内部使用） |
| `--subscriber-id` | `0` | 0..255 | 单进程直接指定订阅者编号（`run_topology.sh` 内部使用） |
| `--cpu` | 不绑定 | 0..65535 | 单进程绑定到指定 CPU（`run_topology.sh` 内部使用） |
| `--subscribe-mode` | `auto` | `auto` / `all` / `single` | 订阅者进程订阅全部 topic 还是单个 topic；协议 v12 起 `auto` 恒为 `all` |
| `--daemon-cpu` | 继承调用方 | CPU 编号 | 把 `plexusd` 单独绑到一个 CPU；用于单核上限和隔离测试 |

全局 topic 数不受限制，总 topic 数只受 1 GiB arena 与系统内存约束。
`--topic-size` 决定每个 topic 的 ring 容量，布局来自 `src/lib/shm_protocol.h`：
ring 头 `sizeof(plx_shm_ring_t)` = 256 B、每个槽 `sizeof(plx_shm_slot_t)` = 4112 B，
最小区域为 `256 + PLX_SHM_MIN_SLOTS(2) × 4112 = 8480 B`（4 KiB 页对齐后可用 3 个槽）。
`PERF_TOPIC_SIZE_MIN` 由头文件布局在编译期算出，`perfTX/perfRX --print-topic-size-min`
会打印它，`run_perf.sh` 读取该输出做范围校验。槽按最大 payload 固定分配
（每槽 4112 B），因此槽数只取决于区域大小：64 KiB 区域 15 个槽，8480 B
最小区域页对齐后 3 个槽。区域由 daemon 按页取整，之后不扩容。

**槽位与速率的匹配（历史背压模型）**：v0.1.1 及以前，最小区域在多写者或多订阅者并发时
会在瞬时突发下打满，`plx_pub` 返回 `PLX_ERR_AGAIN`（现名 `PLX_ERR_BUSY`）。
v0.1.2 起发布路径不再因慢订阅者背压，订阅者只取最新值；协议 v11 起仅在
“没有可覆盖的槽”时返回 `PLX_ERR_BUSY`（其余槽被暂停/未回收写者独占，或只剩最后一个
已提交样本），因此正常负载下 `pub_errors` 预期为 0，`loss` / `gaps` 只作覆盖统计。

`run_topology.sh` 因此在未显式给 `--topic-size` 时按拓扑自动放大：
每 topic 订阅者数 `>=2` 或 `writers>=2` 用 `1048576`（254 槽），
每 topic 订阅者数 `>=16` 用 `4194304`（1019 槽），单写单读仍用 `65536`（15 槽）。
协议 v12 起共享订阅槽已移除，单 topic 订阅数不再受限：`--subscribe-mode auto` 直接用 `all`，
脚本不再做按 topic 分片的强制校验（`PLX_SHM_MAX_SUBSCRIBERS` 不存在时自动跳过）。
显式给出的值不被改写；CSV 的 `topic_size` / `topic_slots` 两列记录实际值与
由 `src/lib/shm_protocol.h` 布局推导出的槽数，报告与阶段二数据对比时必须带上
这两列，否则不同容量的结果不可比：**3 槽数据（`--topic-size 8480` 或 `12512`）
与 254/1019 槽数据在容量维度不可直接对比**。单个 topic 区域受
`PLXD_MAX_ARENA_BYTES`（1 GiB）约束，4 MiB 远低于上限；但 `--topics` 不宜随
`--topic-size` 一起放大，多个大区域叠加会耗尽 1 GiB arena。

`--size` 是 Plexus `plx_pub` 的 `len`，也是 RX 每帧的 `msg->len`。由于
`PLX_MAX_PAYLOAD` 为 4096，报文头必须计入总长度，因此最小为 32。脚本还支持
`--no-build` 跳过 `make`，以及 `-h/--help`。

多组运行时，脚本为每组生成独立的 topic 名，避免组间串包：不显式给 topic 时
使用 `perf.g<组号>t<序号>`；显式给 `--topics` 时给每个名字加 `.g<组号>` 后缀。
每组一个 TX 进程和一个 RX 进程，全部 RX 先并行启动并等到 `PERF_RX_READY`，
随后全部 TX 并行启动，使多组压力真正重叠。

## 报文格式

本机同架构通信，报文字段直接使用主机字节序，不作为跨机协议：

| 偏移 | 字段 | 类型 | 说明 |
| --- | --- | --- | --- |
| 0 | `magic` | uint32 | 固定 `0x50455246`（"PERF"） |
| 4 | `version` | uint16 | 固定 `2`（v2 起 `reserved` 改作 `writer_id`，仅 perf 内部协议） |
| 6 | `flags` | uint16 | 0=DATA，1=END，2=WARMUP |
| 8 | `payload_size` | uint32 | 含 32 字节头的总长度 |
| 12 | `reserved` | uint32 | v2 起为 `writer_id`（0..15），用于多写者序号分桶 |
| 16 | `seq` | uint64 | DATA 从 1 递增；END 为 0 |
| 24 | `tx_ns` | uint64 | 发送前 `CLOCK_MONOTONIC` 纳秒时间 |

DATA 帧的 `payload_size` 等于命令行 `--size`；END 帧固定为 32 字节，只用于
通知 RX 精确退出。RX 校验 `magic`、`version`、`payload_size` 是否等于
`msg->len`，并区分 DATA/END。每个 topic 独立计数与独立发 END 帧，RX 需要
等到**每个写者各发来的** END 才判定 `done=1`：`writers=N` 时共需
`N × topics` 个 END（按 `writer_id` 去重，同一写者重发的 END 不重复计数）。

## 多写者与多订阅者

- **多写者**：每个 `perfTX` 进程有自己的 `writer_id`（0..15），只递增自己的
  `seq`。`perfRX` 为每个 `writer_id` 单独维护 `last_seq` / `have_last_seq`，
  因此不同写者交替到达不会被误判为 `out_of_order` 或 `seq_gaps`；某个写者的
  序号缺口才计入 `seq_gaps`。`--writers N` 只用于校验 `writer_id < N` 和决定
  END 帧总数，进程本身仍由 `run_topology.sh` 拉起。
- **多订阅者**：同一 topic 起 `N` 个 `perfRX` 进程，各自 `plx_subscribe`，
  各自独立统计。聚合时**不把订阅者 pps 相加**（它们看到的是同一份发布流），
  而是分别给出订阅者 pps 的 min/median/max 和 p99 的 min/median/max；发布流
  pps 取各写者 `actual_pps` 之和。CPU 则把所有进程（写者+订阅者）相加，
  并换算成占单核的百分比。
- **术语**：共享 ring 按预留顺序提交，单写者场景严格保序，因此序号回退
  只可能是同一 seq 的重复投递。`perf_rx` 的两个字段同源累加：
  `duplicates`（推荐口径）与 `out_of_order`（沿用旧名，为兼容既有脚本保留）。
  两者数值恒等。
- **两条独立判据**，报告必须分开写，不要合成一句 "validation failed"：
  - **完整性（是否漏收）**：`去重后包数 == 发布数`、`malformed == 0`、END 帧齐全
    → pass。重复投递不影响完整性。
  - **一致性（序号是否连续无重复）**：`seq_gaps == 0` 且 `duplicates == 0` → pass。
  - 注意 `seq_gaps` 是"发布端放弃过的序号数"（stall 超时或 drop 模式），
    **不等于订阅者漏收**；只要去重后包数对得上，就不该判丢包。

### 多写者的 p99 来自协议，不是丢包

共享内存后端是 **MPSC 预留式环**：`plx_pub` 先原子推进 `reserve_pos` 拿到逻辑位置，
再用 CAS 独占一个可覆盖的槽位，写完 payload 后提交该槽并单调推进 `committed_pos`。
读者只看 `committed_pos` 的最新位置：写者 A 抢到位置 N 后被调度走、写者 B 抢到 N+1 并先提交时，
读者直接读到 N+1，不会等 N；A 恢复后只能换位置重试。因此多写者档的 p99 尖峰来自
调度与绕环重试，不是 perf 的计数错误，也不是丢包。

判据很简单：**`seq_gaps == 0` 且 `loss == 0`** 时，尖峰全部来自预留-提交乱序；
一旦 `seq_gaps > 0` 或 `loss > 0` 才是真问题（脚本会直接判失败）。

实测（2 核、256 B、block、stall、subscribers=2、3 s、每写者 50k pps）：

| writers | published_pps | 订阅者 p99 | gaps | loss |
|---|---|---|---|---|
| 1 | 49,998.0 | 53 / 129 µs | 0 | 0 |
| 2 | 99,991.5 | 76 / 77 µs | 0 | 0 |
| 4 | 199,982.6 | 89 / 92 µs | 0 | 0 |

固定**聚合**速率 200k（每写者 200k/w）、subscribers=2 的对照更能说明问题：
w1 最差 p99 155 µs / max 1345 µs，w2 p99 68 µs / max 633 µs，
w4 p99 69 µs / max 620 µs —— 写者变多、每写者目标速率变低后 p99 反而下降。
**单写者档（writers=1）没有预留-提交乱序，可直接作为对照基线。**

需要和另一件事分开看：2 核上 4 写者 + N 订阅者本身已经超订
（如 4w × 4s @50k 实测 `all=130.403%`），操作系统调度抢占会放大 p99。报告引用
多写者 p99 时必须同时说明"协议预留乱序"与"核数不足导致的抢占"这两层成因，
不能只归给其中一个。

### 多订阅者扇出是共享读，吞吐不随订阅者数增长

共享内存的扇出**不是**每个订阅者复制一份数据：所有订阅者共享同一个环，
每个订阅者在进程本地维护读游标。协议 v12 起发布不做容量背压：慢订阅者只会让
最新值覆盖更快，`again_count` 仅在无可覆盖槽位时出现（正常负载为 0），
聚合 pps 取决于 CPU 与回调处理能力，不再由最慢订阅者游标决定。

实测（写者 1、固定目标 200k pps、2 核、256 B、block、stall、3 s；v0.2.0 时代数据，槽位与背压口径为旧协议）：

| subscribers | 订阅者 pps（min–max） | 订阅者 p99（min–max） | 全部进程 CPU | again_count/wait_ms | slots |
|---|---|---|---|---|---|
| 1 | 200,001.5 | 49 µs | 43.8% | 289,900 / 136.8 | 14 |
| 2 | 199,986–199,999 | 124–145 µs | 67.8% | 0 / 0 | 253 |
| 4 | 199,952–200,000 | 202–332 µs | 154.1% | 261 / 0.1 | 253 |
| 8 | 134,906–135,024 | 900–2182 µs | 182.5% | 96,242 / 46.1 | 253 |
| 16 | 58,637–58,655 | 2657–11,530 µs | 178.8% | 10,762 / 8.4 | 1018 |

s=1 那一行的 `again_count` 很高是旧协议下只有 14 槽（`--topic-size 65536`）导致的背压；
stall 模式下这些背压最终都成功发出（`loss=0`），但会计入 `again_wait_ms`。
s≥8 时 2 核已经装不下 1 写 + 8/16 个订阅者的回调，聚合 pps 掉到目标的 67% / 29%，
全部档位 `seq_gaps=0`、`loss=0`、`duplicates=0`。

因此引用多订阅者结论时必须带上每行 CSV 的 `topic_size`/`topic_slots` 与
`again_count`/`again_wait_ms`，否则无法区分是 CPU 饱和、回调处理能力，还是
环太小导致的无可用槽位。

## 指标定义

TX 每个 topic 输出一行 `perf_tx_topic ...`，并额外输出一行汇总 `perf_tx ...`：

- `packets`：成功 `plx_pub` 的 DATA 帧数。
- `bytes`：DATA 帧字节数，不含 END 帧。
- `actual_pps`：DATA 帧数 / 从发送开始前到结束帧后的单调时长。
- `throughput_mbps`：DATA 比特数 / 同一时长，按 1 Mbps = 1,000,000 bit/s。
- `pub_errors`：`plx_pub` 非 `PLX_OK` 的次数；`end_sent` 表示该类 END 帧是否成功；
  `end_topics` 是成功发出 END 的 topic 数。
- `topics`：本次涉及的 topic 数；`target_total_pps` 是 `--rate × topics`。

RX 每个 topic 输出一行 `perf_rx_topic ...`，并额外输出一行汇总 `perf_rx ...`：

- `packets/bytes`：该 topic 通过校验的 DATA 帧数/字节数。
- `min/avg/p50/p95/p99/max_latency_us`：从发送端 `tx_ns` 到回调执行时的
  `CLOCK_MONOTONIC` 单向延迟，单位微秒。直方图按 1 微秒分桶覆盖 0..100 ms，
  `over_limit` 统计超出范围，分位数为直方图近似值。汇总行把各 topic 的直方图
  合并后重新取分位，`min`/`max` 取各 topic 的极值。
- `actual_pps/throughput_mbps`：按该 topic 收到第一个 DATA 帧到收到 END 的时长
  计算，口径与 TX 接近。
- `seq_gaps`：序号间隙总数（发布端放弃过的序号数，不等于漏收）；
  `duplicates`：同一 writer 的 seq 不大于前序的帧数，即重复投递数；
  `out_of_order`：与 `duplicates` 同源累加，为兼容旧脚本保留的别名；
  `malformed`：头部/长度非法帧数；`time_errors`：时钟异常帧数。
- `done/valid`：是否收到该 topic 的 END、是否至少有一个有效 DATA 帧且没有
  畸形/时钟错误。
- `cpu_pct`：进程 CPU 时间 / 实际墙钟时长，`CLOCK_PROCESS_CPUTIME_ID` 计。
  单线程进程上限约 100%，多线程或跨多核才会超过 100%；多进程聚合值（CSV 的
  `tx_cpu_pct`/`rx_cpu_pct`）是各进程之和，可超过 100%。分母取该端实际的
  测量墙钟（TX 从计时起点到发送窗口真正结束，RX 从首个 DATA 帧到 END），
  不是名义 `--duration`，因此发送跟不上时不会把 CPU 比例算大。该值只覆盖
  计时窗口，不含预热。
- `warmup_ms`/`rx_idle_mode`/`shared_histogram`：本行对应的生效参数，便于事后
  判断数字是在什么模式下测出来的。
- `TOPIC_STATS topic=...`：RX 结束前按 topic 输出一行，来自 `plx_topic_stats`，
  包含 `publishes` / `notifications` / `wakes` / `waiters`，可直接用 grep/awk
  读取通知合并效果。

daemon 侧默认每 5 秒输出一行 `plexusd: stats ...`；设置 `PLXD_NOTIFY_DEBUG=1`
后还会逐次输出 `plexusd: wake topic=... waiters=... wake_seq=...`。高频压测
不建议长期开启逐次 wake 日志。

延迟包含 `plx_pub` 写入 ring、futex 唤醒和同步回调，属于端到端单机单向延迟，
不包含应用层 ACK（当前 API 也没有 ACK）。

## 测量方法与稳定性（2026-11-25）

压测数字要能当基准用，必须先固定测量口径。这一轮改造的点：

- **统一结束时刻**：`perf_rx_print_topic` 不再自己取时钟，改为打印循环之前取
  一次 `end_ns` 由所有 topic 共用。原先每个 topic 各自取时钟，第 k 个 topic 的
  elapsed 会包含前 k-1 个 topic 的百分位扫描耗时（每个主题 4×100001 次累加），
  256 topic 时会让排在后面的 topic 的 per-topic pps 系统性偏低 1–2%。
- **预热**：TX 在正式计时前先按同一节奏发 `--warmup-ms`（默认 200 ms）的预热
  帧（`PERF_FLAG_WARMUP`），把共享 ring 的映射、分支预测与缓存带入稳态。
  预热帧在 RX 侧直接丢弃，不计入包数、延迟或序列统计，也不影响"首个 DATA 帧
  到 END 帧"的计时边界。预热不计入 `cpu_pct`。
- **重复采样**：`--repeat N`（默认 3）每轮完整重跑一次收发，逐轮输出全表，
  最后给出 `pps/p50/p95/p99/max/loss/cpu` 的中位数与极差。单轮结果不作结论。
- **直方图内存**：`PERF_TOPIC_HISTOGRAM_MAX` 从 64 降到 16。单进程 topic 数
  超过该阈值时改用一份进程级共享直方图（逐 topic 分位显示为 0，聚合行仍有效），
  避免 800 KB/topic × 256 topic ≈ 205 MB 的私有直方图。计时窗口开始前用
  `perf_rx_touch_histogram` 按页触达全部直方图，把缺页开销移出测量窗口。
  分位数定义不变：1 微秒分桶、0..100 ms、超出计入 `over_limit`。
- **RX 空闲策略**：`--rx-idle-mode block|spin`，默认 `block`。`block` 时 RX
  连续空转 `PERF_SPIN_PASSES`（2000）次后即使多 topic 也短阻塞 1 ms，主动让出
  CPU；`spin` 时永远不阻塞、常驻吃满一核。**这个开关会显著改变延迟数字**，
  两种模式的实测差异见下节，报告里必须注明用的哪一种。
- **环境指纹**：脚本每次运行先打印 `uname -r`、CPU 型号、`nproc`、
  `scaling_governor`、`/dev/shm` 大小、`ulimit -n` 与 `Cpus_allowed_list`，
  并与物理机数据对比时作为前提条件一起记录。

`--rx-idle-mode` 两种模式的实测差异（1 topic、5 kpps、256 B、3 s、`--repeat 3`、
16 vCPU 容器）：

| 模式 | pps 中位数 | p50 | p95 | p99 | RX CPU |
| --- | --- | --- | --- | --- | --- |
| `block`（默认） | 4999.1 | 27 µs | 36 µs | 72 µs | 5.6% |
| `spin` | 4999.8 | 2 µs | 5 µs | 12 µs | 100% |

两者吞吐都精确跟随目标速率、`loss=0`；差别全在延迟与 CPU 占用上。`block`
模式把 RX 的 CPU 从 100% 降到约 5%，代价是 p50 抬到 27 µs——这个抬升来自
短阻塞窗口本身，不是测量误差。需要最低延迟时用 `spin`，需要和其它进程共享
CPU 时用 `block`。

## 构建与运行

```bash
# 在仓库根目录执行
make -C perf

# 单进程多 topic：3 个 topic 各 1 kpps，单进程收、单进程发
perf/script/run_perf.sh --topics perf.a,perf.b,perf.c --rate 1000 \
    --size 256 --duration 5

# 多进程组并发：3 组进程，每组 2 个 topic，共 6 组 TX/RX 进程
perf/script/run_perf.sh --groups 3 --topics-per-group 2 --rate 1000 \
    --size 256 --duration 5

# 高吞吐 + 多组
perf/script/run_perf.sh --groups 2 --topics-per-group 2 --rate 50000 \
    --size 1024 --duration 10

# 跳过构建，直接使用已有二进制
perf/script/run_perf.sh --no-build --topics perf.a,perf.b --rate 5000 \
    --size 1024 --duration 3

# 基准口径：5 轮独立采样 + 机器可读 CSV + 固定 RX 空闲策略
perf/script/run_perf.sh --no-build --topic perf.base --rate 20000 \
    --size 256 --duration 5 --repeat 5 --csv /tmp/perf.csv \
    --warmup-ms 500 --rx-idle-mode spin

# 拓扑：2 个写者 + 4 个订阅者，绑定在 cpu0/cpu1，按轮转分配
perf/script/run_topology.sh --cpus 0,1 \
    --writers 2 --subscribers 4 --topics 1 --rate 50000 \
    --size 256 --topic-size 65536 --duration 5 --repeat 3 \
    --csv /tmp/topology.csv
```

`perf/Makefile` 强制 `-Werror`，调用方只能追加 `CFLAGS`。脚本会用
`perf/build/bin/plexusd` 自行启动并等待 `arena ready`，不需要手工再起一个 daemon。

脚本流程：

1. 解析 `--groups`/`--topics-per-group` 并生成每组 topic 列表；
2. 按参数构建（除非 `--no-build`）；`--topic-size` 的下限取自
   `perfTX --print-topic-size-min`，脚本不硬编码；
3. 打印环境指纹（内核、CPU、nproc、governor、`/dev/shm`、`ulimit -n`、
   `Cpus_allowed_list`）与全部生效参数；
4. 对每一轮 `--repeat`：启动 `plexusd` 并等待 `arena ready`，**并行**启动全部
   `perfRX`，逐个等待 `PERF_RX_READY`，再**并行**启动全部 `perfTX`；
5. 等待全部进程退出，读取 `perf_tx_topic`/`perf_rx_topic`/`perf_tx`/`perf_rx`；
6. 用 awk 打印三张表：逐 topic、逐进程、全局汇总，并做一致性校验；
7. 全部轮次结束后打印 `=== repeat summary ===`（中位数 / min / max / 极差），
   若给了 `--csv` 则每轮追加一行 16 列的机器可读记录。

校验规则：每个进程组要求 TX `pub_errors=0`、`end_sent=1`、RX `done=1`、
`valid=1`、`malformed=0`；`loss` / `seq_gaps` 只表示最新值模型下被覆盖的中间
消息，不作为失败条件。任一进程组不满足上述条件则立即以非 0 退出并保留该轮日志。
全部轮次成功时删除临时日志。

脚本头部使用 `set -u -e -o pipefail`：任何未定义变量、未捕获的失败命令或
管道中段失败都会让脚本立即以非 0 退出，而不是带着错误继续跑下一轮。

### 拓扑脚本 `run_topology.sh`

`run_topology.sh` 面向"多核 × 多写者 × 多订阅者"，与 `run_perf.sh` 的
"多进程组"是两套不同口径：

1. 解析 `--cpus`（`0`、`0,1`、`0-3` 或混合），未给时取 `/proc/self/status`
   的 `Cpus_allowed_list`；`--subscribers` 支持 `0`（仅发布端）到
   `PERF_SUBSCRIBERS_MAX`（256），超过单 ring 槽位时按 `--subscribe-mode` 自动分片；
   `--daemon-cpu` 可把 daemon 单独绑核；
2. 按 `--pin round-robin`（默认）把写者和订阅者依次轮转分配到 CPU 列表，
   每进程用 `taskset -c` 绑定；`--pin none` 时不绑定；
3. 打印 `pid=... role=perfTX writer=N affinity=...` 形式**实际** pid→cpu 映射
   （从 `/proc/<pid>/status` 读回，不是只打印意图）；
4. 先起 `plexusd` 等 `arena ready`，然后并行起全部 `perfRX`，逐个等
   `PERF_RX_READY`；全部到齐后并行起全部 `perfTX`。写者与订阅者都先把自己的
   标签追加到同一个 barrier 文件（`--barrier-path/--barrier-expect`），等
   `writers + subscribers` 条记录齐备后由最先到齐的一方写入统一启动时间戳
   （`--barrier-lead-ms` 提前量），其它进程轮询读取该时间戳对齐窗口起点。
   这样既不依赖固定 sleep，也避免写者早于订阅者注册时包被静默丢弃
   （`plx_shm_reserve` 在 `active_subscribers==0` 时返回 NOTFOUND，后端按
   `PLX_OK` 处理）；
5. 收集每个写者、每个订阅者的输出，按写者求和得到发布流 pps，按订阅者给出
   pps 与 p99 的 min/median/max，CPU 汇总所有进程并折算成单核百分比；
6. 校验分两条独立结论打印，不再合成一句 `validation failed`：
   `completeness`（完整性）= 收到 END、`malformed=0`、`done=1`；
   `consistency`（一致性）= `duplicates=0`。`seq_gaps` 和 `loss` 是最新值模型下
   允许的覆盖现象，只作统计，不作为失败条件。**任意一类失败都让脚本非 0 退出**。
   写者的 `pub_errors` 单独打印为 `WARN` 并计入 `pub_errors_total`；`--keep-logs`
   可强制保留日志；
7. 给了 `--csv` 时按 24 列写每个写者一行、每个订阅者一行（含
   `topic_size`/`topic_slots`/`again_mode`/`again_count`/`again_wait_ms`/
   `duplicates`/`gaps`）。

### 基线脚本 `run_baseline.sh`

`run_baseline.sh` 固定运行一组 8 核和 2 核拓扑场景，供 v0.3.0 开发期做
版本间对比，不依赖完整 CI：

```bash
perf/script/run_baseline.sh --out perf/build/baseline
```

输出：

- `<out>/<case>.log`：每个场景的完整 `run_topology.sh` 输出；
- `<out>/summary.tsv`：offered / published / per-sub pps / p99 / dup；
- `<out>/environment.txt`：内核、nproc、GCC、git 提交和时间。

默认每个场景 3 秒、200ms 预热；2 核场景用 `taskset -c 0,1` 包住整个脚本。
`--no-build` 可跳过 `make -C perf`。

直接运行二进制时，示例：

```bash
perf/build/bin/perfRX --topics perf.a,perf.b --rate 1000 --size 256 \
    --duration 5 --timeout-ms 10000 > /tmp/perf_rx.log 2>&1 &
perf/build/bin/perfTX --topics perf.a,perf.b --rate 1000 --size 256 \
    --duration 5
wait
cat /tmp/perf_rx.log
```

## CSV 列定义

`--csv PATH` 在文件头写一行列名，之后每轮追加一行：

| 列 | 含义 |
| --- | --- |
| `groups` | `--groups` 进程组数 |
| `topics_per_group` | 每组 topic 数 |
| `size` | payload 总字节数（含 32 B 头） |
| `rate` | 每 topic 目标 pps |
| `round` | 轮次，从 1 开始 |
| `duration_s` | 本轮 `--duration` 秒数（各档可不同，便于对齐样本量） |
| `tx_packets` | 本轮 TX 成功发送的 DATA 帧总数 |
| `rx_packets` | 本轮 RX 通过校验的 DATA 帧总数 |
| `loss` | `tx_packets - rx_packets` |
| `pps` | 各进程 `actual_pps` 之和（并发吞吐，不是单窗口口径） |
| `p50_us`/`p95_us`/`p99_us` | 各进程分位的最大值（worst-of-processes） |
| `max_us` | 各进程最大延迟的最大值 |
| `tx_cpu_pct`/`rx_cpu_pct` | 各进程 CPU 占用之和，可超过 100% |

`p50/p95/p99` 在多进程场景取"最差进程"而不是合并直方图，是为了让不同进程组
之间的问题不被平均掉；需要合并口径时看 `perf_rx` 汇总行的单进程结果。

### 拓扑 CSV（`run_topology.sh --csv`）

拓扑脚本用另一套 24 列表头，**每个写者一行、每个订阅者一行**：

| 列 | 含义 |
| --- | --- |
| `writer_id` | 写者编号；订阅者行为空 |
| `subscriber_id` | 订阅者编号；写者行为空 |
| `cpu_set` | 该进程实际绑定的 CPU（来自 `/proc/<pid>/status` 的 `Cpus_allowed_list`；多核形如 `0-1`，逗号换成 `;` 以免破坏 CSV） |
| `size` | payload 总字节数（含 32 B 头） |
| `rate` | 每写者每 topic 目标 pps |
| `round` | 轮次，从 1 开始 |
| `duration_s` | 本轮 `--duration` 秒数 |
| `topic_size` | 本轮实际使用的 `--topic-size`（未显式指定时由拓扑自动放大） |
| `topic_slots` | 由区域大小与协议布局推导出的槽数：`(round_up(topic_size, page) - sizeof(ring)) / sizeof(slot)` |
| `again_mode` | `stall` 或 `drop` |
| `again_count` | 该行对应进程组累计遇到的 `PLX_ERR_BUSY` 次数；协议 v11 起仅在无可覆盖槽位时出现，正常负载预期为 0 |
| `again_wait_ms` | 背压累计等待毫秒；订阅者行填所有写者之和 |
| `duplicates` | 订阅者行填同一 seq 的重复投递数；写者行填 0 |
| `gaps` | 订阅者行填 `seq_gaps`（发布端放弃过的序号数，不等于漏收）；写者行填 0 |
| `tx_packets` | 写者行填**成功发布**的 DATA 帧数（只在 `PLX_OK` 后自增）；订阅者行填本轮发布总数 |
| `rx_packets` | 订阅者行填收到的 DATA 帧数（含重复）；写者行填 0 |
| `loss` | 订阅者行填 `tx_total - (rx_packets - duplicates)`，即按去重后的唯一包数计算；写者行填 0 |
| `pps` | 该进程自己的 `actual_pps`（不做跨订阅者求和） |
| `p50_us`/`p95_us`/`p99_us`/`max_us` | 订阅者行的延迟分位；写者行为空 |
| `tx_cpu_pct` | 写者行的 CPU 占用百分比 |
| `rx_cpu_pct` | 订阅者行的 CPU 占用百分比 |

跨进程汇总（发布流 pps、订阅者 pps 的 min/median/max、p99 的 min/median/max、
全部进程 CPU 合计与占单核百分比、loss 与校验结果、topic_size/slots 与 again 统计）
由脚本直接打印，不写进 CSV。

## 示例输出

单进程 3 topic：

```text
config: groups=1 topics="perf.a,perf.b,perf.c" rate=1000pps/topic size=256B duration=3s timeout_ms=8000

=== per topic (group:topic) ===
grp  topic                tx_pkts   rx_pkts    loss     rx_pps   p50_us   p95_us   p99_us     max_us   gaps   bad    ok
1    perf.c                  3000      3000       0    999.733   29.000   62.000   84.000    231.887      0     0   yes
1    perf.b                  3000      3000       0    999.770   35.000   69.000   92.000    238.425      0     0   yes
1    perf.a                  3000      3000       0    999.983   39.000   82.000  108.000    256.193      0     0   yes

=== per process ===
grp  topics    tx_pkts    rx_pkts     tx_pps     rx_pps   p50_us   p99_us   max_us    verdict
1         3       9000       9000   2999.867   2999.946   36.000   99.000  256.193       pass

=== aggregate (1 process groups, 3 topics) ===
metric                            total
tx_packets                         9000
rx_packets                         9000
loss                                  0
rx_bytes                        2304000
tx_pub_errors                         0
seq_gaps                              0
malformed                             0
RX latency (us) worst-of-processes: min=3 avg=39.422 p50=36 p95=72 p99=99 max=256
perf comparison passed; logs removed
```

3 组进程 × 每组 2 topic：

```text
config: groups=3 topics="perf.g1t1,perf.g1t2 | perf.g2t1,perf.g2t2 | perf.g3t1,perf.g3t2" ...

=== per process ===
grp  topics    tx_pkts    rx_pkts     tx_pps     rx_pps   p50_us   p99_us   max_us    verdict
3         2       4000       4000   1999.527   1999.591   35.000   95.000  132.448       pass
2         2       4000       4000   1999.832   1999.866   40.000  102.000  151.861       pass
1         2       4000       4000   1999.794   1999.847   40.000   98.000  132.751       pass

=== aggregate (3 process groups, 6 topics) ===
tx_packets                        18000
rx_packets                        18000
loss                                  0
```

## shared memory 的 topic 数量与内存（2026-11-16）

daemon 已移除全局 256 topic 上限，改用动态 topic 记录与开放寻址哈希索引；
总 topic 数只受 1 GiB arena 和系统内存约束。perf 每进程最多 1024 topic，
脚本最多 32 组，因此单轮可覆盖 32768 个 topic。压测前必须把
`/dev/shm` 扩到至少 1 GiB（容器默认常为 64 MiB）：

```bash
mount -o remount,size=1G /dev/shm
```

下表为 16 vCPU 容器的实测峰值；PSS 取所有 `plexusd`/`perfTX`/`perfRX`
`/proc/<pid>/smaps_rollup` 之和，arena 为 `/dev/shm` 逻辑文件大小。全部场景
`malformed=0`，每进程 topic 数不超过 1024。下表是历史背压模型的容量实测；
最新值模型下 `loss` / `seq_gaps` 不再作为判据。

| 总 topic | 组 × 每进程 | topic-size | payload | 峰值 PSS | arena | 结果 |
| ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| 256 | 1×256 | 64 KiB | 256 B | 16,496 KB | 16.0 MiB | pass |
| 512 | 1×512 | 64 KiB | 256 B | 32,031 KB | 32.0 MiB | pass |
| 1,024 | 1×1024 | 64 KiB | 256 B | 63,216 KB | 64.0 MiB | pass |
| 2,048 | 2×1024 | 64 KiB | 256 B | 126,058 KB | 128.0 MiB | pass |
| 4,096 | 4×1024 | 64 KiB | 256 B | 251,651 KB | 256.0 MiB | pass |
| 8,192 | 8×1024 | 64 KiB | 256 B | 503,007 KB | 512.0 MiB | pass |
| 16,384 | 16×1024 | 32 KiB | 64 B | 481,386 KB | 512.0 MiB | pass |
| 32,768 | 32×1024 | 12 KiB | 64 B | 307,206 KB | 384.0 MiB | pass |

关键结论：

- 64 KiB/topic 时，16,384 topic 需要 1 GiB arena，部分 topic 的
  `plx_topic_init` 返回 `PLX_ERR_NOMEM`；峰值 PSS 约 937 MB。把
  `--topic-size` 降到 32 KiB 后同一规模通过。
- 32,768 topic 在 64 KiB/topic 下需要 2 GiB arena，超过上限；降到 12 KiB/
  topic（最小合法值）、payload 64 B 后通过。
- **决定内存的是 `--topic-size`，不是 `--size`**。`--size` 是单帧 payload 长度，
  每个 topic 的 ring 区域由 `--topic-size` 固定分配；减小 payload 只能小幅减少
  被触碰的消息页。因此大规模 topic 必须同时调小 `--topic-size`。
- `perfRX` 在单进程 topic 数 >`PERF_TOPIC_HISTOGRAM_MAX`（16）时改用进程级共享
  延迟直方图，逐 topic 的 p50/p95/p99 显示为 0，聚合行和逐进程行仍有有效分位；
  ≤16 topic 保留逐 topic 直方图。阈值从 64 降到 16 是为了在 16~64 topic 场景
  也避免 800 KB/topic 的直方图开销：256 topic 时私有直方图约 205 MB，共享后
  只有一份 800 KB。这是把 32k topic 的 PSS 从 1.76 GB 降到约 300 MB 的关键。

## 已知限制：max 延迟尖峰来自容器宿主

现象：p99 通常在几十到数百微秒，但 `max_latency_us` 偶发数毫秒到二十几毫秒。

这是虚拟化环境的基线，不是库或 perf 工具能修的问题，**不复现、不追查、不优化**：

- 一个不含任何系统调用的纯用户态自旋循环（连续读 `CLOCK_MONOTONIC`）在本容器
  3 次 3 秒采样中，有一次出现 28.03 ms 的连续停顿，另两次 124 µs / 180 µs；
  这与压测里偶发的 28.5 ms 尖峰同量级。
- `taskset` 把 TX/RX 绑到同核、相邻核、跨 NUMA 核分不开它，绑核只改变 p50
  （同核 66 µs，跨核 120–128 µs，差值是跨 CPU 唤醒 IPI），max 仍在 1.1–3.0 ms。
- 容器内 `cpu.max` 无配额，`nr_throttled=0`，无 cpufreq/cpuidle 目录，无内存压力，
  单 NUMA 节点；`/proc/<rx>/schedstat` 的 run_delay 全程 0.000 ms，说明接收线程
  从未"可运行但排队"。

结论：剩余尖峰来自宿主机对 vCPU 的抢占，容器内不可消除。**评估延迟时用 p99/p999，
不要用单个 max**；同一容器上的 max 在不同次运行之间可以差一个数量级以上。

## 已修的延迟开销

不属于上面的宿主基线、可以在代码里压下去的固定开销，perf 侧主要是一项：

1. **TX 混合等待 + 运行期自标定**（`perf/common/perf_common.c`，新增
   `perf_wait_until_ns`、`perf_spin_until_ns`、`perf_spin_calibrate`）：
   `clock_nanosleep` 的唤醒过冲是约 480 µs 的固定成本（500 µs 到 5 ms 的睡眠请求
   都是这个值，说明是 vCPU 退出空闲态的开销，不是定时器粒度），1 kpps 时每包都
   白等一次。改为先睡到"目标时刻减自旋窗口"，再自旋到目标时刻；`--spin-us 0` 可
   退回纯睡眠。窗口不写死：未显式给出时，`perfTX` 启动阶段做 200 次 1 ms 睡眠
   采样，取过冲 99 分位再上浮 25%（钳制 50–5000 µs），因为过冲随宿主负载漂移，
   固定常量会失效或白烧 CPU。`perf_tx` 汇总行回显实际使用的 `spin_us=`。

另外 `perfRX` 在多上下文时不做毫秒级阻塞等待（库的 `plx_poll` 超时精度是毫秒且
只作用于单个上下文，阻塞在一个上下文上会让其它上下文的数据最多多等一个窗口），
单上下文时仍用 1 ms 短阻塞省 CPU。饱和多进程场景下自动标定值可能反而偏大
（标定的是空闲态唤醒过冲），规模压测建议显式给 `--spin-us 0` 或 `200`。

## 边界与限制

- 验证的是 `plexusd` 分配固定区域、lib 直接读写 ring 的本机路径；跨机、网络
  传输不在本工具范围。
- 共享内存的 topic 区域由 daemon 固定分配，全局 topic 数不受限，只受 1 GiB
  arena 与系统内存约束；单 topic 的 `--topic-size` 范围是
  布局下限..1 GiB（v12 为 8480..1073741824，可用
  `perfTX --print-topic-size-min` 查询），区域按页取整且不扩容。大规模配置需按
  `总 topic × topic-size` 估算 arena，并确保 `/dev/shm` 至少 1 GiB。
- perf 使用单进程单上下文；最多 `PERF_TOPICS_MAX`（1024）个 topic / 进程。
  多进程组由脚本并发启动多个进程完成，最多 `--groups 32` 组。
- 每个进程只有一条控制连接；topic 数不增加 socket fd。
- 单进程 topic 数越多，每进程可达 pps 越低；追求总吞吐时应增加进程组，
  而不是增加每进程 topic 数。
- 多 topic 时 RX 以无阻塞轮询处理所有上下文，会占用一个核；这是为了多上下文
  下的低延迟，单 topic 场景会自动回到短阻塞省 CPU 的模式。
- `plx_pub` 没有 ACK，也没有重传；RX 的 `seq_gaps` 反映发布端放弃的序号。
- 目标速率是上限而非硬实时保证；发送落后时不会补发，`actual_pps` 会低于
  `--rate`。高包速下调度、拷贝和回调开销会限制可达吞吐。
- 延迟直方图上限为 100 ms，超出部分只累计到 `over_limit`；分位数为 1 微秒
  分桶近似值。
- 虚拟化宿主的 vCPU 抢占会引入不可控的毫秒级尾延迟（实测纯自旋停顿可达
  28 ms），在容器内无法消除；评估这类环境的尾延迟时应以 p99/p999 为主，
  并把 max 视为环境噪声上限。
- API 用法见 `doc/api-usage.md`，边界和后续迭代见 `doc/development-guide.md`。
