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
             校验拆成"完整性"与"一致性"两条独立结论，拓扑 CSV 扩到 25 列。
  2026-11-26 本分支裁剪为只保留 epoll 后端：删除 --backend/--topic-size
             选项、plexusd 构建与 daemon 托管，CSV 相应减少三列。
-->

# perf 多 topic / 多进程组压测工具

本目录是一组独立的 Plexus 本机收发性能工具：`perfTX` 按目标包速和包长发包，
`perfRX` 统计单向延迟分布与接收吞吐，启动脚本汇总两端指标并打印对比表。
它使用 `doc/api-usage.md` 中的 `plx_open`、`plx_topic_init`、`plx_pub`、
`plx_subscribe`、`plx_poll`、`plx_unsubscribe`、`plx_close`，不修改现有
`demo/procTX` 和 `demo/procRX`，也不修改根 `Makefile`。本分支只保留 epoll
后端（AF_UNIX 数据报），perf 工具直接使用默认后端，没有 `--backend` 开关，
也不需要任何后台 daemon。

## 目录结构

```text
perf/
├── Makefile                 # 构建私有 libplexus.so、perfTX、perfRX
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
`perf/Makefile` 用 `$(wildcard ../src/lib/*.c)` 收集库源码（本分支为
`plexus.c` 与 `backend_epoll.c`）；`perf/` 不修改根 `Makefile`，
现有 `make debug`、`script/run_demo.sh` 和 `demo/procTX`、`demo/procRX`
的行为保持不变。

## 多 topic 的实现方式

库的 `struct plx_ctx_s`（`src/lib/internal.h`）只保存一个 topic、一个 endpoint
和一个回调，`plx_subscribe` 每上下文只允许一个订阅，`plx_unsubscribe` 只接受
订阅 id `1`。因此**多 topic 用"每 topic 一个 `plx_ctx_t`"实现**，没有改库的
订阅模型：

- `perfTX`：`--topics a,b,c` 时打开 3 个上下文，每个上下文持有自己的 topic、
  自己的序号 `seq` 和自己的下一发送时刻，按"最早到期优先"合并调度，因此各
  topic 的实际速率互相独立，不会因为某个 topic 掉队而拖累其它 topic。
- `perfRX`：同样是每 topic 一个上下文、一个订阅、一个回调 `user_data`，
  每个 topic 有独立的序列统计；单进程 topic 数 ≤16 时保留逐 topic 延迟直方图，
  >16 时改用进程级共享直方图以限制内存。主循环对每个上下文调用一次
  `plx_poll(ctx, 0)`，因此单进程可同时接收全部 topic。
- 之所以不扩成"单上下文多订阅"：那会改动 `plx_ctx_s` 的订阅语义、回调分派和
  `plx_unsubscribe` 的 id 规则，`demo/procRX` 与公共 API 的既有行为都需要重新
  验证；用多上下文可以在**完全不改公共 API 语义**的前提下满足压测需求。
- 代价是每个 topic 一个 socket 和一次 `epoll_ctl` 注册。每进程 topic 数由
  `PERF_TOPICS_MAX`（1024）约束，进程组数由脚本的 `--groups`（32）约束。
  真正卡住吞吐的是
  "每进程 topic 数"：单进程 256 topic 只有约 42 万 pps，同样硬件上单进程
  16 topic 可达 1.7–1.8 M pps，详见「单进程 topic 数与进程数的扩展性」。

`--rate` 是**每个 topic** 的目标速率，因此 `--topics a,b,c --rate 1000` 的
总目标速率是 3000 pps；TX 汇总行的 `target_total_pps` 给出该总目标值。

## 参数约定

| 参数 | 默认值 | 范围 | 含义 |
| --- | --- | --- | --- |
| `--topic` | `perf.demo` | 1..64 字节 | 单 topic，等价 `--topics` 只给一个 |
| `--topics` | `perf.demo` | 1..1024 个、逗号分隔、互不重复 | 单进程收发的 topic 列表 |
| `--groups` | `1` | 1..32 | 并发 TX/RX 进程组数 |
| `--topics-per-group` | `1` | 1..1024 | 每组使用的 topic 数 |
| `--rate` | `1000` | 1..1,000,000 pps | **每 topic** 目标发包速率 |
| `--size` | `256` | 32..4096 字节 | 包含 32 字节报文头的 payload 总长度 |
| `--duration` | `5` | 1..3600 秒 | TX 发送数据帧的时长 |
| `--timeout-ms` | `duration*1000+5000` | 1000..3,600,000 | RX 等待结束帧的上限 |
| `--spin-us` | 自动标定 | 0..5000 | TX 每次等待末尾的自旋窗口；0 表示纯睡眠，见下节 |
| `--warmup-ms` | `200` | 0..60000 | 正式计时前先发一段预热帧，不计入任何统计 |
| `--rx-idle-mode` | `block` | `block` / `spin` | RX 空闲策略；`spin` 常驻吃满一核以换取更低延迟 |
| `--again-mode` | `stall` | `stall` / `drop` | `stall` 等到成功并统计等待；`drop` 重试 1 s 后放弃（产生真实序号空洞，不可用于吞吐结论） |
| `--repeat` | `3` | 1..50 | 独立采样轮数；汇总表给出中位数与极差 |
| `--csv` | 无 | 文件路径 | 每轮一行的机器可读结果 |
| `--cpus` | 进程可用集合 | 如 `0`、`0,1`、`0-3` | 拓扑可用的 CPU 列表（`run_topology.sh` 使用） |
| `--writers` | `1` | 1..16 | 发布者进程数；每个写者有自己的 `writer_id` |
| `--subscribers` | `1` | 1..16（`PERF_SUBSCRIBERS_MAX`） | 同一 topic 的订阅者进程数 |
| `--pin` | `round-robin` | `round-robin` / `none` | 进程按 CPU 列表轮转绑定，并打印 pid→cpu 映射 |
| `--writer-id` | `0` | 0..15 | 单进程直接指定写者编号（`run_topology.sh` 内部使用） |
| `--subscriber-id` | `0` | 0..15 | 单进程直接指定订阅者编号（`run_topology.sh` 内部使用） |
| `--cpu` | 不绑定 | 0..65535 | 单进程绑定到指定 CPU（`run_topology.sh` 内部使用） |

epoll 后端没有 ring 区域，`plx_topic_init` 只做参数校验（`max_size` 必须
大于 0 但数值被忽略），因此不存在"槽位不够导致背压"这一类参数问题。
并发规模只受进程数、每进程 topic 数与 `ulimit -n` 约束，见下文「边界与限制」。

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
- **已知限制**：epoll 后端的多 endpoint 非阻塞发布是"部分成功"语义——某个
  订阅者队列满返回 `PLX_ERR_AGAIN` 时，已经投递给其他订阅者的那一份不会回滚。
  调用方若整帧重试，先收到的那几个订阅者会收到重复帧。该行为已记录在
  `doc/known-limitations.md` 第 2 节，属既有语义限制、不是回归，perf 不改库，
  因此多订阅者 + epoll 的高负载档需按此口径解读。
- **术语**：AF_UNIX `SOCK_DGRAM` 单写者对单端点严格保序，因此单写者场景下
  序号回退**只可能是同一 seq 的重复投递**，不是真正的乱序。`perf_rx` 的两个
  字段同源累加：`duplicates`（推荐口径）与 `out_of_order`（沿用旧名，为兼容
  既有脚本保留）。两者数值恒等。
- **两条独立判据**，报告必须分开写，不要合成一句"validation failed"：
  - **完整性（是否漏收）**：`去重后包数 == 发布数`、`malformed == 0`、END 帧齐全
    → pass。重复投递不影响完整性。
  - **一致性（序号是否连续无重复）**：`seq_gaps == 0` 且 `duplicates == 0` → pass。
  - 注意 `seq_gaps` 是"发布端放弃过的序号数"（stall 超时或 drop 模式），
    **不等于订阅者漏收**；只要去重后包数对得上，就不该判丢包。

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

延迟包含 `plx_pub` 发送、AF_UNIX 投递、事件唤醒和同步回调，
属于端到端单机单向延迟，
不包含应用层 ACK（当前 API 也没有 ACK）。

## 测量方法与稳定性（2026-11-25）

压测数字要能当基准用，必须先固定测量口径。这一轮改造的点：

- **统一结束时刻**：`perf_rx_print_topic` 不再自己取时钟，改为打印循环之前取
  一次 `end_ns` 由所有 topic 共用。原先每个 topic 各自取时钟，第 k 个 topic 的
  elapsed 会包含前 k-1 个 topic 的百分位扫描耗时（每个主题 4×100001 次累加），
  256 topic 时会让排在后面的 topic 的 per-topic pps 系统性偏低 1–2%。
- **预热**：TX 在正式计时前先按同一节奏发 `--warmup-ms`（默认 200 ms）的预热
  帧（`PERF_FLAG_WARMUP`），把套接字路径、分支预测与缓存带入稳态。预热帧在
  RX 侧直接丢弃，不计入包数、延迟或序列统计，也不影响"首个 DATA 帧到 END 帧"
  的计时边界。预热不计入 `cpu_pct`。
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
  `scaling_governor`、`ulimit -n` 与 `Cpus_allowed_list`，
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
    --size 256 --duration 5 --repeat 3 \
    --csv /tmp/topology.csv
```

脚本流程：

1. 解析 `--groups`/`--topics-per-group` 并生成每组 topic 列表；
2. 按参数构建（除非 `--no-build`）；
3. 打印环境指纹（内核、CPU、nproc、governor、`ulimit -n`、
   `Cpus_allowed_list`）与全部生效参数；
4. 对每一轮 `--repeat`：**并行**启动全部 `perfRX`，逐个等待
   `PERF_RX_READY`，再**并行**启动全部 `perfTX`；
5. 等待全部进程退出，读取 `perf_tx_topic`/`perf_rx_topic`/`perf_tx`/`perf_rx`；
6. 用 awk 打印三张表：逐 topic、逐进程、全局汇总，并做一致性校验；
7. 全部轮次结束后打印 `=== repeat summary ===`（中位数 / min / max / 极差），
   若给了 `--csv` 则每轮追加一行 16 列的机器可读记录。

校验规则：每个进程组要求 TX `pub_errors=0`、`end_sent=1`、RX `done=1`、
`valid=1`、`seq_gaps=0`、`malformed=0`，且 TX/RX 包数相等；任一进程组不满足
则立即以非 0 退出并保留该轮日志。全部轮次成功时删除临时日志。

脚本头部使用 `set -u -e -o pipefail`：任何未定义变量、未捕获的失败命令或
管道中段失败都会让脚本立即以非 0 退出，而不是带着错误继续跑下一轮。

### 拓扑脚本 `run_topology.sh`

`run_topology.sh` 面向"多核 × 多写者 × 多订阅者"，与 `run_perf.sh` 的
"多进程组"是两套不同口径：

1. 解析 `--cpus`（`0`、`0,1`、`0-3` 或混合），未给时取 `/proc/self/status`
   的 `Cpus_allowed_list`；`--subscribers` 上限为 `PERF_SUBSCRIBERS_MAX`（16），
   超限直接报错；
2. 按 `--pin round-robin`（默认）把写者和订阅者依次轮转分配到 CPU 列表，
   每进程用 `taskset -c` 绑定；`--pin none` 时不绑定；
3. 打印 `pid=... role=perfTX writer=N affinity=...` 形式**实际** pid→cpu 映射
   （从 `/proc/<pid>/status` 读回，不是只打印意图）；
4. 并行起全部 `perfRX`，逐个等 `PERF_RX_READY`；全部到齐后并行起全部
   `perfTX`。写者与订阅者都先把自己的标签追加到同一个 barrier 文件
   （`--barrier-path/--barrier-expect`），等 `writers + subscribers` 条记录
   齐备后由最先到齐的一方写入统一启动时间戳（`--barrier-lead-ms` 提前量），
   其它进程轮询读取该时间戳对齐窗口起点。这样既不依赖固定 sleep，
   也避免写者早于订阅者注册时包被静默丢弃（epoll 对不存在的 topic 目录
   直接返回成功，不记录数据）；
5. 收集每个写者、每个订阅者的输出，按写者求和得到发布流 pps，按订阅者给出
   pps 与 p99 的 min/median/max，CPU 汇总所有进程并折算成单核百分比；
6. 校验分两条独立结论打印，不再合成一句 `validation failed`：
   `completeness`（完整性）= 每个订阅者去重后包数等于 `tx_total`、`malformed=0`、
   `done=1`；`consistency`（一致性）= `seq_gaps=0` 且 `duplicates=0`。
   **只有完整性失败才让脚本非 0 退出**——已知的 epoll 多端点重复投递会造成
   一致性 fail，但那是 `doc/known-limitations.md` 第 2 节的既有语义，不代表丢包。
   写者的 `pub_errors` 单独打印为 `WARN` 并计入 `pub_errors_total`；`--keep-logs`
   可强制保留日志；
7. 给了 `--csv` 时按 22 列写每个写者一行、每个订阅者一行（含
   `again_mode`/`again_count`/`again_wait_ms`/`duplicates`/`gaps`）。

多订阅者在 epoll 后端有一个必须知道的口径限制，见上文「多写者与多订阅者」。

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

拓扑脚本用另一套 22 列表头，**每个写者一行、每个订阅者一行**：

| 列 | 含义 |
| --- | --- |
| `writer_id` | 写者编号；订阅者行为空 |
| `subscriber_id` | 订阅者编号；写者行为空 |
| `cpu_set` | 该进程实际绑定的 CPU（来自 `/proc/<pid>/status` 的 `Cpus_allowed_list`；多核形如 `0-1`，逗号换成 `;` 以免破坏 CSV） |
| `size` | payload 总字节数（含 32 B 头） |
| `rate` | 每写者每 topic 目标 pps |
| `round` | 轮次，从 1 开始 |
| `duration_s` | 本轮 `--duration` 秒数 |
| `again_mode` | `stall` 或 `drop` |
| `again_count` | 该行对应进程组累计遇到的 `PLX_ERR_AGAIN` 次数；订阅者行填所有写者之和 |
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
全部进程 CPU 合计与占单核百分比、loss 与校验结果与 again 统计）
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

## 并发规模压测（历史：1~256 topic × 1~32 组，epoll）

### 环境与方法

16 vCPU / 15 GiB 容器，AF_UNIX + epoll 后端，每 topic 1 kpps、256 B、3 s，
`--spin-us 0`、`--topics` 固定为 256、组数 1~32 的完整矩阵如下
（`ulimit -n 8192`）。每组是一个 `perfTX` + 一个 `perfRX` 进程对，组内 topic 数由
`--topics-per-group` 决定，组数由 `--groups` 决定；每格跑 2 次取 p99 较优的一轮。
下表统一用 `--spin-us 0`（修复 `perf_wait_until_ns` 之后的推荐配置，理由见
「自旋窗口在饱和场景下的作用」）。

30 格全部通过：`loss=0`、`seq_gaps=0`、`malformed=0`、`rc=0`，最多一档
32 组 × 16 topic 收齐 1,536,000 个包，正确性没有随规模退化。

复现单格（把 `16`/`4` 换成需要的组数和每组 topic 数）：

```bash
ulimit -n 8192   # 16 topic × 32 组会超过默认 1024 的 fd 软限制
perf/script/run_perf.sh --no-build --groups 16 --topics-per-group 4 \
    --rate 1000 --size 256 --duration 3 --spin-us 0
```

### 延迟矩阵

p50（µs），取全部进程中最差的那个：

| 组数 | 1 topic | 2 topic | 4 topic | 8 topic | 12 topic | 16 topic |
| --- | --- | --- | --- | --- | --- | --- |
| 16 | 68 | 14 | 37 | 44 | 117 | 46 |
| 20 | 60 | 481 | 481 | 446 | 378 | 394 |
| 24 | 59 | 488 | 455 | 448 | 419 | 359 |
| 28 | 58 | 510 | 563 | 969 | 1940 | 1056 |
| 32 | 56 | 1009 | 1494 | 1034 | 843 | 1100 |

p99（µs），同样取最差进程：

| 组数 | 1 topic | 2 topic | 4 topic | 8 topic | 12 topic | 16 topic |
| --- | --- | --- | --- | --- | --- | --- |
| 16 | 182 | 3285 | 3470 | 3424 | 3448 | 3437 |
| 20 | 212 | 5030 | 3478 | 3456 | 3524 | 3492 |
| 24 | 166 | 5471 | 3449 | 3950 | 4523 | 3988 |
| 28 | 149 | 5964 | 5971 | 5999 | 6484 | 6949 |
| 32 | 155 | 5960 | 6449 | 5984 | 6020 | 6982 |

`max` 落在 0.5 ms 到 20 ms 之间，单次运行之间差异很大，性质与「已知限制：max
延迟尖峰来自容器宿主」一节相同，不用于横向比较。

修复 `perf_wait_until_ns` 之前，多 topic 行的 p50 是 5.5–7 ms（24/28/32 组 ×
2..16 topic），本次修复后降到 0.36–1.94 ms，同一容器、同一参数；p99 仍在 3–7 ms，
那部分才是进程数超过核数后的排队，见下一节。

### 拐点在哪里

矩阵的形态按"单 topic / 多 topic"分成两组，真正的分界是**进程数是否超过可用核数**：

- **单 topic 行（任意组数）**：p50 始终 56–68 µs。单 topic 时 `perfRX` 用 1 ms
  短阻塞，进程再多也不烧满 CPU（32 组 64 进程时整机仅 9.2%），所以 p50 不受规模
  影响；p99 在 149–212 µs，同样干净。
- **多 topic 行（≥ 2 topic）**：16 组时 p50 仍只有 14–117 µs，20 组以上抬到
  0.36–1.94 ms，p99 从约 3.4 ms 抬到 6–7 ms，此后 24/28/32 组 × 2..16 topic 都停在
  同一量级，继续加规模只让数值缓慢漂移而不改变形态。

对照 CPU 占用可以看出这不是收发路径变慢，而是进程数超过核数后的排队：

| 配置 | 进程数（TX+RX） | CPU | p50 | p99 |
| --- | --- | --- | --- | --- |
| 8 组 × 16 topic | 16 | 58.3% | 6 µs | 21 µs |
| 16 组 × 16 topic | 32 | 99.1% | 68 µs | 3020 µs |
| 24 组 × 16 topic | 48 | 98.9% | 414 µs | 3747 µs |
| 32 组 × 16 topic | 64 | 98.8% | 1030 µs | 9098 µs |
| 20 组 × 1 topic | 40 | 8.4% | 69 µs | 148 µs |
| 32 组 × 1 topic | 64 | 9.2% | 60 µs | 150 µs |

（延迟与 CPU 取自同一次运行的采样窗口，`--spin-us 0`。）

8 组 = 16 个进程，正好等于 16 vCPU，每个 RX 都能独占一个核，p50 只有 6 µs；16 组 =
32 个进程，每个核要分时跑两个进程，而多 topic 的 RX 都用无阻塞轮询、都会把核占满，
于是 p50 由调度排队决定，从 6 µs 跳到 68 µs，再随组数继续抬到 1 ms。多 topic 时 RX
必须在多个上下文之间轮询，无法用长时间阻塞换 CPU，所以这条路绕不开。

结论：在这个容器里，**"每组多 topic"与"多组并发"不能同时要低延迟**。想要 p50
几十微秒，就把组数控制在核数一半以内（本机 ≤ 8 组），或每组只跑 1 个 topic；
要验证 16~32 组的规模，就接受亚毫秒到毫秒级 p50，用 p99 判断是否退化。

### 单进程 topic 数与进程数的扩展性（吞吐上限）

上面是延迟矩阵，这一节换成「给足目标速率、看最多能发多快」。全部 256 B、
`--spin-us 0`、每次 1 s、`loss=0`、`rc=0`，数字是逐进程 pps 求和（聚合 pps）：

| 配置 | 进程数 | 聚合 pps | p50 | p99 | CPU |
| --- | --- | --- | --- | --- | --- |
| 1 组 × 16 topic | 2 | 526,846 | 3 µs | 10 µs | 18.7% |
| 1 组 × 64 topic | 2 | 501,081 | 6 µs | 17 µs | 18.8% |
| 1 组 × 256 topic | 2 | 421,955 | 18 µs | 41 µs | 18.6% |
| 2 组 × 256 topic | 4 | 725,993 | 20 µs | 47 µs | 30.7% |
| 4 组 × 256 topic | 8 | 1,118,220 | 26 µs | 76 µs | 54.1% |
| 8 组 × 256 topic | 16 | 1,358,282 | 32 µs | 3152 µs | 94.6% |
| 12 组 × 128 topic | 24 | 1,546,822 | 1121 µs | 5253 µs | — |
| 16 组 × 16 topic | 32 | 1,480,020 | 497 µs | 5059 µs | 96.0% |
| 16 组 × 64 topic | 32 | 1,565,249 | 1685 µs | 6168 µs | 98.2% |
| 16 组 × 128 topic | 32 | 1,453,228 | 1810 µs | 6613 µs | — |
| 16 组 × 256 topic | 32 | 1,207,776 | 1358 µs | 7155 µs | 96.0% |
| 32 组 × 4 topic | 64 | 1,266,629 | 222 µs | 10169 µs | 97.9% |
| 32 组 × 16 topic | 64 | 1,296,917 | 980 µs | 11033 µs | 98.9% |

三条从表里读出来的规律：

1. **单进程的 topic 数是负优化**：同一台机器，1 个 TX 进程跑 16 topic 能出
   526 k pps（实际受 `--rate 200000` × 16 的目标上限约束），64 topic 降到 501 k，
   256 topic 只剩 422 k。单进程多 topic 时每次发送都要在 N 个上下文里挑最早到期的
   一个，N 越大调度开销越大；256 topic 时单进程上限约 42 万 pps。
2. **加进程比加 topic 划算**：从 1 组 × 256 topic（42 万）到 4 组 × 256 topic
   （112 万），同样 4096 个 topic 只是换成了 8 个进程，吞吐翻了 2.6 倍。
3. **16 vCPU 的聚合天花板约 1.5–1.6 M pps**：进程数达到 32（= 2×核数）以后，
   表格最右几行都停在 1.2–1.6 M pps，再增加到 64 个进程也只有 1.27–1.31 M。
   此时 CPU 已 96–99%，瓶颈是每进程轮询多上下文的纯用户态开销。

因此「16 组 × 256 topic」在优化前基线上的实际能力是：**聚合约 1.2 M pps、延迟 p50 约 1.2 ms /
p99 约 6.5 ms**（256 B 报文，约 2.4 Gbps）。想要更高总吞吐，应减少每进程
topic 数、增加进程组。

规模再往上抬没有收益：32 组 × 256 topic（64 个进程、8192 个 topic）实测聚合
仅 973 k pps，反而比 16 组更低，而且 p99 撞到直方图的 100 ms 上限（`over_limit`
大量累计），属于过载而非有效能力。

报文变大时 pps 会降、带宽会升。16 组 × 256 topic、4096 B、每 topic 1000 pps 时：

| 指标 | 数值 |
| --- | --- |
| 聚合 pps | 960,614 |
| 聚合带宽 | 31.5 Gbps |
| p50 / p99 | 1.0 ms / 6.5 ms |
| 每进程 pps | 约 58,000 – 60,000 |

此时 TX 侧每进程已在 `sendto` 里搬 237 MB/s，瓶颈从调度换成内存拷贝。

### 动态缓存 / 批量接收优化后的复测（2026-11-12）

按「端点元数据缓存 + inotify」「动态缓存槽」「非阻塞发送 + AGAIN 背压」
「epoll recvmmsg / io_uring 批量接收」四项优化后，用 epoll 后端复测。
统一条件：`--spin-us 0`、`ulimit -n 65536`、`--timeout-ms 30000`；3 组配置的
`loss=0`、`seq_gaps=0`、`malformed=0`、`pub_errors=0`。

| 配置 | 报文 | 聚合 pps | p50 | p99 | 说明 |
| --- | --- | --- | --- | --- | --- |
| 1 组 × 256 topic | 256 B | 438,640 | 36 µs | 86 µs | 旧 16 槽约 204 k，动态槽约 2.1× |
| 16 组 × 256 topic | 256 B | 1,128,239 | 958 µs | 8,976 µs | 与优化前约 1.2 M 基本持平，CPU 已饱和 |
| 16 组 × 256 topic | 4096 B | 927,716 | 1,598 µs | 13,514 µs | 约 30.4 Gbps，优化前 31.5 Gbps |

读法：动态槽位的收益集中在**单上下文交替发布很多 topic**的场景（204 k → 439 k）；
16 组 × 256 topic 受 32 个进程争抢 16 vCPU 的调度成本限制，聚合吞吐没有提升，
说明这一档已经到 CPU 天花板，而不是端点缓存或接收批处理的问题。

旧 io_uring 后端的批量接收与共享内存后端都已从本分支移除；本分支只有
epoll 后端，上面的优化路径就是当前代码的状态。

### 32 组 × 16 topic 早期失败：既不在事件循环，也不在通信接口

早期版本用 `--spin-us 0` 跑 32 组 × 16 topic 会失败（脚本非 0 退出，32 个 RX 合计
只收到 766,374 / 1,536,000 个包，只有 7 个进程等到 END 帧）。定位结论是**等待策略
的缺陷**，不是 epoll 事件循环，也不是 AF_UNIX 通信接口：

- **不在事件循环**：失败轮对 32 个 TX 的 `/proc/<pid>/syscall` 连续采样 3562 次，
  `clock_nanosleep` 命中 2118 次、`running` 275 次、**`sendto`（44）为 0 次**；
  `wchan` 为 `hrtimer_nanosleep`。发送端从未卡在 socket 上。
- **不在通信接口**：让 32 个 TX 发布到**没有任何订阅者**的 topic（`sendto` 不可能
  因接收队列满而阻塞），只要机器上另有 32 个忙轮询的 perfRX，TX 仍从 3.0 s 拖到
  16.2 s；换成 32 个 `yes` 空转进程同样拖到 24.0 s。队列/阻塞不是必要条件。
- **根因在 `perf_wait_until_ns`**：原实现在 `spin_ns == 0` 时**先**调用
  `perf_sleep_until_ns(deadline_ns)`，**再**判断 `deadline_ns <= now_ns`。于是即使
  目标时刻早已过去，每个包仍要付一次完整休眠。
- **代价有多大**：单独测 `clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME)`，目标时刻
  在 0–10 µs 之前（刚过期）时平均耗时约 490 µs；在 50 µs 之前时只要 4–10 µs。而
  16 topic × 1000 pps 的包间隔只有 62.5 µs，远小于 490 µs，发送端必然落后；落后后
  本应立即跳过等待并成串补发，原实现却继续休眠，于是每包固定烧掉约 490 µs，
  速率被锁死在约 2000 包/秒（实测 2233 pps），越跑越落后直到 RX 超时。
- **修复**：把"目标时刻已过"的判断移到自旋分支之前（`perf/common/perf_common.c`
  的 `perf_wait_until_ns`）。修复后 `--spin-us 0` 在 32 组 × 16 topic 下通过：
  3 次运行 p50 1041 / 1072 / 1071 µs、p99 6126 / 7720 / 6476 µs，
  RX 全部 1,536,000 / 1,536,000 包、`done=32/32`。

通信接口层本身另有一条真实约束，与上面的失败无因果关系但值得记录：AF_UNIX 数据报接收队列深度受 `net.unix.max_dgram_qlen` 限制（本容器为 10）。旧版发送 socket 为阻塞模式，订阅方停止取包时第 11 个 `plx_pub` 会阻塞到队列腾空（实测 401 ms）；当前发送 socket 已改为非阻塞，队列满时返回 `PLX_ERR_AGAIN`，`perfTX` 会短重试并把未送达计数写入 `pub_errors`。

### 自旋窗口在饱和场景下的作用

修复后 `--spin-us` 在 32 组 × 16 topic 下的对照（3 次运行，取 p50 / p99，单位 µs）：

| 配置 | `--spin-us` | p50 | p99 | 结果 |
| --- | --- | --- | --- | --- |
| 32 组 × 16 topic | 0（纯睡） | 1041 / 1072 / 1071 | 6126 / 7720 / 6476 | pass |
| 32 组 × 16 topic | 200 | 1018 / 1891 / 1078 | 9783 / 10334 / 7792 | pass |
| 32 组 × 16 topic | 858（自动标定） | 5850 / 4503 / 6725 | 15928 / 15101 / 14429 | pass |

24 组与 28 组各跑两轮，下表为 p50 / p99 区间（µs）：

| 配置 | 0（纯睡） | 200 | 自动（858） |
| --- | --- | --- | --- |
| 24 组 × 16 topic | 374–909 / 3652–5988 | 414–556 / 4499–6481 | 5431–5564 / 11573–14527 |
| 28 组 × 16 topic | 611–1518 / 6030–7491 | 544–697 / 6753–6988 | 5725–5862 / 15323–15815 |

结论：**饱和多进程场景下自动标定值反而最差**。标定测的是空闲态的唤醒过冲（本机
约 858 µs），而 16 topic 的包间隔只有 62.5 µs；自旋窗口大于包间隔时，每次等待都
退化成整窗自旋，64 个进程同时烧 CPU，p50 从约 1 ms 涨到 5–7 ms。规模压测建议显式
给 `--spin-us 0` 或 `200`。默认的自动标定面向单进程、低包速场景。

串行对照（同一晚上，32 组 × 16 topic，3 次）：`spin=0` 与 `spin=200` 基本同档，
`spin=858` 明显更差。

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

不属于上面的宿主基线、可以在代码里压下去的固定开销有三项：

1. **TX 混合等待 + 运行期自标定**（`perf/common/perf_common.c`，新增
   `perf_wait_until_ns`、`perf_spin_until_ns`、`perf_spin_calibrate`）：
   `clock_nanosleep` 的唤醒过冲是约 480 µs 的固定成本（500 µs 到 5 ms 的睡眠请求
   都是这个值，说明是 vCPU 退出空闲态的开销，不是定时器粒度），1 kpps 时每包都
   白等一次。改为先睡到"目标时刻减自旋窗口"，再自旋到目标时刻；`--spin-us 0` 可
   退回纯睡眠。窗口不写死：未显式给出时，`perfTX` 启动阶段做 200 次 1 ms 睡眠
   采样，取过冲 99 分位再上浮 25%（钳制 50–5000 µs），因为过冲随宿主负载漂移，
   固定常量会失效或白烧 CPU。`perf_tx` 汇总行回显实际使用的 `spin_us=`。
2. **端点缓存按 topic 分槽**（`src/lib/internal.h`、`src/lib/plexus.c`）：原来
   单个 `cache_dir`/`cache_info`/`cache` 槽位，多 topic 交替发布时每包 `strcmp`
   失配从而重扫目录；首轮改为 16 槽 LRU（`struct plx_cache_slot_s` 数组 +
   `cache_clock`），本轮进一步改为动态扩容槽位并为每个槽注册 inotify 监听，
   缓存命中时发布热路径不再 `lstat`/`opendir`。同时把 `/tmp/plx-<uid>` 的属主/权限校验结果缓存在
   `plx->runtime_ready`。
3. **批量取包**（`src/lib/backend_epoll.c`）：原来每次 `plx_poll` 只
   `epoll_wait` 一个事件、只 `recv` 一个数据报；改为单次 poll 内用
   `recvmmsg`（最多 8 个/批），连续取到 `EAGAIN`（上限 `PLX_POLL_BATCH`=32），
   显著减少等待/唤醒往返。

另外 `perfRX` 在多上下文时不做毫秒级阻塞等待（库的 `plx_poll` 超时精度是毫秒且
只作用于单个上下文，阻塞在一个上下文上会让其它上下文的数据最多多等一个窗口），
单上下文时仍用 1 ms 短阻塞省 CPU。

单 topic、1 kpps、256 B、3 s、各 5 次（epoll 后端，同机串行执行）：

| 构建 | p50 | p95 | p99 | 平均 max |
| --- | --- | --- | --- | --- |
| 修复前（HEAD 310f954） | 125.4 µs | 213.4 µs | 293.0 µs | 624.5 µs |
| 修复后（自动标定自旋） | **37.2 µs** | **72.0 µs** | **110.0 µs** | 569.2 µs |

p50/p95/p99 的改善稳定可复现；平均 max 只小幅下降，因为单次采样是否撞上宿主
抢占基本是随机的，不属于可控范围。

自旋窗口取值的影响（`--spin-us` 扫描，单 topic、256 B、3 s、每个取值 2 次）：

| 包速 | `--spin-us 0`（纯睡）p50 / p99 | `--spin-us 200` p50 / p99 | 自动标定 p50 / p99 |
| --- | --- | --- | --- |
| 1 kpps | 126 / 300 µs | 127 / 359 µs | **43–59 / 100–112 µs** |
| 10 kpps | 30 / 102 µs | **2 / 36 µs** | 2–3 / 17–66 µs |

1 kpps 时 200 µs 窗口小于实测过冲（~480 µs），与纯睡几乎无差别；10 kpps 时窗口
已覆盖整个 100 µs 间隔，早已接近最优。自动标定在两种包速下都取到合适窗口。

## 边界与限制

- epoll 后端验证本机 AF_UNIX 直接投递。跨机、网络传输不在本 demo 范围。
- 每个上下文最多一个订阅，多 topic 用"每 topic 一个上下文"实现，最多
  `PERF_TOPICS_MAX`（1024）个 topic / 进程；多进程组由脚本并发启动多个进程完成，
  最多 `--groups 32` 组（即 32 个 TX + 32 个 RX 进程同时收发）。
- epoll 后端大规模组（例如 16×1024 topic）需要 `ulimit -n 65536`：每个 topic
  一个 socket，RX 与 TX 两侧各需同等数量；默认软限制 1024 与 8192 都不够。
- 单进程 topic 数越多，每进程可达 pps 越低：有真实订阅者时 16 topic ≈ 52 万、
  64 topic ≈ 50 万、256 topic ≈ 42 万（仅 TX、无订阅者时 16 topic 可达 178 万，
  因为不用轮询接收）。因此追求总吞吐时应增加进程组，而不是增加每进程 topic 数。
- 多 topic 时 RX 以无阻塞轮询处理所有上下文，会占用一个核；这是为了多上下文
  下的低延迟，单 topic 场景会自动回到短阻塞省 CPU 的模式。
- `plx_pub` 没有 ACK，也没有重传；RX 的 `seq_gaps` 反映观察到的丢失/乱序。
- 目标速率是上限而非硬实时保证；发送落后时不会补发，`actual_pps` 会低于
  `--rate`。高包速下调度、拷贝和回调开销会限制可达吞吐。
- 延迟直方图上限为 100 ms，超出部分只累计到 `over_limit`；分位数为 1 微秒
  分桶近似值。
- 虚拟化宿主的 vCPU 抢占会引入不可控的毫秒级尾延迟（实测纯自旋停顿可达
  28 ms），在容器内无法消除；评估这类环境的尾延迟时应以 p99/p999 为主，
  并把 max 视为环境噪声上限。
- API 用法见 `doc/api-usage.md`，边界和后续迭代见 `doc/development-guide.md`。
