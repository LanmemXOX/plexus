<!--
创建日期: 2026-11-10
功能: 说明 perfTX/perfRX 延迟与吞吐对比 demo 的目录、参数、协议和指标。
历史:
  2026-11-10 新增 perf demo 设计说明与使用文档。
  2026-11-11 补充 io_uring 后端切换方式，修正延迟口径中的唤醒描述。
-->

# perf 延迟与吞吐对比 demo

本目录是一组独立的 Plexus 本机收发性能 demo：`perfTX` 按目标包速和包长发包，
`perfRX` 统计单向延迟分布与接收吞吐，启动脚本汇总两端指标并打印对比表。
它只使用 `doc/api-usage.md` 中的 `plx_open`、`plx_pub`、`plx_subscribe`、
`plx_poll`、`plx_unsubscribe`、`plx_close`，不修改现有 `demo/procTX` 和
`demo/procRX`，也不修改根 `Makefile`。

## 目录结构

```text
perf/
├── Makefile                 # 构建私有 libplexus.so、perfTX、perfRX
├── README.md                # 本说明
├── include/
│   └── perf_common.h        # 参数、报文头、计时接口和常量
├── common/
│   └── perf_common.c        # 参数解析、CLOCK_MONOTONIC 计时和绝对休眠
├── perfTX/
│   └── main.c               # 发送端：限速、打时间戳、结束帧、吞吐统计
├── perfRX/
│   └── main.c               # 接收端：延迟直方图、分位延迟、序列统计
└── script/
    └── run_perf.sh          # 启动 RX/TX、等待就绪、汇总对比表
```

构建产物放在 `perf/build/`，由根目录 `.gitignore` 的 `build/` 规则忽略。
`perf/` 不修改根 `Makefile`，现有 `make debug`、`script/run_demo.sh` 和
`demo/procTX`、`demo/procRX` 的行为保持不变。

## 参数约定

启动脚本默认值如下，所有范围在脚本和 C 参数解析中都会检查：

| 参数 | 默认值 | 范围 | 含义 |
| --- | --- | --- | --- |
| `--topic` | `perf.demo` | 1..64 字节 | 收发双方使用的完整 topic |
| `--rate` | `1000` | 1..1,000,000 pps | TX 目标发包速率，RX 仅用于配置展示 |
| `--size` | `256` | 32..4096 字节 | 包含 32 字节报文头的 payload 总长度 |
| `--duration` | `5` | 1..3600 秒 | TX 发送数据帧的时长 |
| `--timeout-ms` | `duration*1000+5000` | 1000..3,600,000 | RX 等待结束帧的上限 |

`--size` 是 Plexus `plx_pub` 的 `len`，也是 RX 每帧的 `msg->len`。由于
`PLX_MAX_PAYLOAD` 为 4096，报文头必须计入总长度，因此最小为 32。脚本还支持
`--no-build` 跳过 `make`，以及 `-h/--help`。

## 报文格式

本机同架构通信，报文字段直接使用主机字节序，不作为跨机协议：

| 偏移 | 字段 | 类型 | 说明 |
| --- | --- | --- | --- |
| 0 | `magic` | uint32 | 固定 `0x50455246`（"PERF"） |
| 4 | `version` | uint16 | 固定 1 |
| 6 | `flags` | uint16 | 0=DATA，1=END |
| 8 | `payload_size` | uint32 | 含 32 字节头的总长度 |
| 12 | `reserved` | uint32 | 固定 0 |
| 16 | `seq` | uint64 | DATA 从 1 递增；END 为 0 |
| 24 | `tx_ns` | uint64 | 发送前 `CLOCK_MONOTONIC` 纳秒时间 |

DATA 帧的 `payload_size` 等于命令行 `--size`；END 帧固定为 32 字节，只用于
通知 RX 精确退出。RX 校验 `magic`、`version`、`payload_size` 是否等于
`msg->len`，并区分 DATA/END。

## 指标定义

TX 输出一行 `perf_tx ...`：

- `packets`：成功 `plx_pub` 的 DATA 帧数。
- `bytes`：DATA 帧字节数，不含 END 帧。
- `actual_pps`：DATA 帧数 / 从发送开始前到结束帧后的单调时长。
- `throughput_mbps`：DATA 比特数 / 同一时长，按 1 Mbps = 1,000,000 bit/s。
- `pub_errors`：`plx_pub` 非 `PLX_OK` 的次数；`end_sent` 表示 END 是否成功。

RX 输出一行 `perf_rx ...`：

- `packets/bytes`：成功通过校验的 DATA 帧数/字节数。
- `min/avg/p50/p95/p99/max_latency_us`：从发送端 `tx_ns` 到回调执行时的
  `CLOCK_MONOTONIC` 单向延迟，单位微秒。直方图按 1 微秒分桶覆盖 0..100 ms，
  `over_limit` 统计超出范围，分位数为直方图近似值。
- `actual_pps/throughput_mbps`：按 RX 从收到第一个 DATA 帧到收到 END 的时长
  计算，口径与 TX 接近；对比表仍同时给出两端值和百分比差。
- `seq_gaps`：序号间隙总数；`out_of_order`：序号不大于前序的帧数；
  `malformed`：头部/长度非法帧数；`time_errors`：时钟异常帧数。
- `done/valid`：是否收到 END、是否至少有一个有效 DATA 帧且没有畸形/时钟错误。

延迟包含 `plx_pub` 发送、AF_UNIX 传递、事件后端唤醒（epoll 或 io_uring）
和同步回调，属于端到端单机单向延迟，不包含应用层 ACK（当前 API 也没有 ACK）。

## 构建与运行

```bash
# 在仓库根目录执行
make -C perf
perf/script/run_perf.sh --rate 1000 --size 256 --duration 5

# 高吞吐示例：目标 100k pps、4 KB 帧、10 秒
perf/script/run_perf.sh --rate 100000 --size 4096 --duration 10

# 跳过构建，直接使用已有二进制
perf/script/run_perf.sh --no-build --rate 5000 --size 1024 --duration 3
```

默认使用库的默认后端（epoll）。`perf/Makefile` 会把 `CPPFLAGS` 透传给编译，
所以可以按与根工程相同的方式切到 io_uring 后端：

```bash
make -C perf clean
make -C perf CPPFLAGS="-DPLX_BACKEND=PLX_BACKEND_IO_URING"
perf/script/run_perf.sh --no-build --rate 200000 --size 32 --duration 5
```

切换后端后必须先 `make -C perf clean`，否则会复用上一个后端的对象文件。
`perf/build/` 由根目录 `.gitignore` 的 `build/` 规则忽略。

脚本流程：

1. 按参数构建（除非 `--no-build`）；
2. 启动 `perfRX`，等待日志出现 `PERF_RX_READY`；
3. 启动 `perfTX`，传入相同的 topic、rate、size、duration；
4. 等待两端退出，读取 `perf_tx`/`perf_rx` 行；
5. 用 awk 打印 packets/bytes/pps/throughput、延迟分位和序列统计对比表。

成功时脚本以 0 退出并删除临时日志；失败时保留日志路径，打印两端日志后
以非 0 退出。直接运行二进制时，示例：

```bash
perf/build/bin/perfRX --topic perf.demo --rate 1000 --size 256 \
    --duration 5 --timeout-ms 10000 > /tmp/perf_rx.log 2>&1 &
perf/build/bin/perfTX --topic perf.demo --rate 1000 --size 256 \
    --duration 5
wait
cat /tmp/perf_rx.log
```

## 示例输出

```text
config: topic=perf.demo rate=1000 size=256 duration=2 timeout_ms=8000
=== perf comparison (topic=perf.demo rate=1000pps size=256B duration=2s) ===
metric                           perfTX         perfRX
packets                            2000           2000
bytes                            512000         512000
actual_pps                      999.806        999.871
throughput_mbps                   2.048          2.048
...
RX latency (us): min=8.426 avg=131.057 p50=129.000 p95=211.000 p99=321.000 max=743.640
actual_pps delta: 0.00%
throughput delta: 0.00%
```

两端计时口径接近，实际 `actual_pps` 仍可能因调度、系统负载和首包时刻而出现
小幅差异；延迟的分位值来自 1 微秒直方图。对比吞吐和延迟时应同时看
`actual_pps`、`throughput_mbps` 与分位延迟，而不是只看目标 `--rate`。

## 边界与限制

- 只验证本机 AF_UNIX 直接投递；跨机、daemon、网络传输不在本 demo 范围。
- 每个上下文最多一个订阅；RX 只订阅一个 topic，TX 只发布一个 topic。
- `plx_pub` 没有 ACK，也没有重传；RX 的 `seq_gaps` 反映观察到的丢失/乱序。
- 目标速率是上限而非硬实时保证；发送落后时不会补发，`actual_pps` 会低于
  `--rate`。高包速下调度、拷贝和回调开销会限制可达吞吐。
- 延迟直方图上限为 100 ms，超出部分只累计到 `over_limit`；分位数为 1 微秒
  分桶近似值。
- 当前库的单上下文单订阅和同步回调语义来自 `inc/plexus/plexus.h`；API 用法
  见 `doc/api-usage.md`，边界和后续迭代见 `doc/development-guide.md`。
