# Plexus

Plexus **v0.33.0 实验版**在 Linux 上同步 topic 的最新完整值。应用通过本机共享内存发布与订阅，`plexusd` 可以在固定成员或动态加入的节点间传播订阅并同步小样本。各节点保留独立的 arena，跨机更新异步可见。

- [业务事件循环](doc/api-usage.md#事件循环)用 `plx_sub` 和 `plx_timer` 登记任务，`plx_run` 驱动回调。首次 PUB、SET 自动复用或创建 topic。
- [受限内存实验](doc/scale.md#v0330-受限内存实验)在 64 MiB、禁用交换的 cgroup 内测试 2 万个 4 B 状态。完整版本的三进程总 PSS 中位数为 12.43 MiB，进程组峰值中位数为 13.94 MiB。
- [大规模收发](doc/scale.md)已在回环网络验证 56 个 daemon、12 万个跨机名称和 180768 条投递关系。本机单通配模式验证 65536 个名称，使用 `--client-topics` 限制每个业务连接的引用数。
- [按需网络路由](doc/scale.md)支持各节点独立配置源和镜像配额。一个通配模式可同时消费本机和多个远端的具体名称，纯中继可以零映射运行。
- [路由容量与回收](doc/two-node.md#路由容量与回收)允许通过 `capacity 255` 扩展网络目录，按需开启 `reclaim 5000` 回收空闲动态路由。
- [按 topic 调度](doc/flow.md#按-topic-调度)支持在源端配置优先级、目标最低频率、最大年龄和动态聚合窗口。
- [对等组网](doc/mesh.md#对等组网)使用 `domain peer 0x1` 和 `mesh auto`，支持通过一个 UDP 邻居加入、分区内继续通信和重连。
- [自动拓扑与多跳](doc/mesh.md)支持 `mesh observe` 观测和 `mesh auto` 转发。可在单台 Linux 上运行[隔离网络实验](doc/mesh-lab.md)。
- [聚合、备用路径与带宽调度](doc/flow.md)支持小样本紧凑打包、直连中断时经指定节点中继、恢复切回和按链路质量调整发送频率。
- [双机实验指南](doc/two-node.md)包含内核 UDP、DPDK 实验口、配置参数、验收命令和报文格式。
- [本机 API](doc/api-usage.md)通过 `plx_snapshot` 可以在不推进订阅游标的情况下读取最新小样本及其版本、年龄。
- [`plx_set` 写前等待](doc/set.md)在提交本条后立即返回。上一条的本机回调和远端接管尚未完成时，下一条才等待。可用 `plx_set_wait` 单独确认末条。
- **通配订阅**　直接调用 `plx_sub(ctx, "node-info*", cb, NULL)`，回调从 `msg->topic` 取得实际名称。详见[匹配规则](doc/api-usage.md#通配订阅)。
- **上线与重启**　任一方可以先启动。应用重启时仅重建自己的上下文。新订阅跳过历史值，离线期间的命令不补发。跨机首次发现和订阅登记的时间边界见[双机指南](doc/two-node.md#上线与重启)。
- **升级提示**　本机布局升级为 v29，更新本机库和 daemon 后重启。网络仍为 v3，按需路由的登记规格已改变，需整组升级。启用新功能请更新各节点 daemon，所有节点的 `aggregate compact`、`mesh`、`backup`、`capacity` 配置和 `reclaim` 开关必须一致，`mesh` 和 `backup` 互斥。详见[修复记录](doc/verification.md#v091-评审核查)。依赖 v0.7.1 同步返回语义的调用方需在提交后显式调用 `plx_set_wait`。源码统一为 UTF-8 无 BOM，LF 换行。

## 虚拟双机验证

```sh
sh script/verify_virtual.sh udp
# 已安装 DPDK 和 memif PMD 时，可同时跑两组
sh script/verify_virtual.sh all
```

每个节点单独运行 daemon 和业务进程。示例用 `export 1 imu.*` 和 `export 2 controller.*` 约定源，在应用首次初始化完整名称时登记编号。两个方向都以 `final=10000` 为验收条件。测试不需要接管物理网卡。故障用例和指标见[双机实验指南](doc/two-node.md)。

## 快速开始

```sh
make -j4 debug
make check
```

单机可直接运行 `build/bin/plexusd`，或通过 `build/bin/plexusd --config examples/local.conf` 加载本机配额。配置文件用 `network off` 关闭网络，`network on` 启用组网。启动时读取一次，修改后重启 daemon。旧的 `--net` 入口继续可用。参见[启动配置](doc/two-node.md#启动配置)。

两台设备使用相同的构建，先将 [a.conf](examples/a.conf) 和 [b.conf](examples/b.conf) 的 IPv4 地址换成实验口地址，按需取消 `device` 行的注释并填写本机接口名。A 和 B 分别执行对应一列，daemon 保持运行，应用在新终端启动。

| 顺序 | A | B |
| --- | --- | --- |
| 1 | `build/bin/plexusd --config examples/a.conf` | `build/bin/plexusd --config examples/b.conf` |
| 2 | 等两端出现 `members=3` | `build/bin/plxsync b` |
| 3 | `build/bin/plxsync a` | 等待最终序号 10000 |

示例启用实验性 `sync 1000 200`。每个对端每 1 ms 最多取一帧最新值，同帧容纳多个小 topic，200 ms 后可再次确认静态值。普通 UDP 适合先验证配置。要由 daemon 直接管理独立实验口，使用 `make dpdk` 和[指定 PCI 设备的配置](doc/two-node.md#dpdk-直管实验口)。两端仅限可信实验链路。

## 演进摘要

| 版本 | 核心变化 |
| --- | --- |
| v0.33.0 | 客户端精简映射索引，daemon 按连接分配通知页，通配匹配项按下标分页。 |
| v0.32.0 | 1 至 8 B 状态采用 192 B 四槽布局，槽顺序锁同时记录提交版本。 |
| v0.31.0 | 本机目录项缩至 64 B，网络登记起点按需分配。 |
| v0.30.0 | 压缩进程内映射和绑定，通配匹配共享登记，按需分配远端起点及大对象记录。 |
| v0.29.0 | 复测多源重叠订阅、重启和 12 万个跨机名称，提供原生进程内存测量。 |
| v0.28.0 | 按节点合并相同订阅，PUB 按出口和路径限速聚合发送，SET 独立调度。 |
| v0.27.0 | 保留默认直接唤醒，高扇出 PUB 可按连接数合并通知。 |
| v0.26.0 | 按需增长连接表、分段订阅位图和 SET 确认集合。 |
| v0.25.0 | 微型状态压缩到 256 B，镜像、大对象和连接通知按需扩展。 |
| v0.24.0 | 共享名称池、按代际绑定目录和轻量客户端引用。 |
| v0.23.0 | 统一启动配置、入网开关、网口校验以及本机配额。 |
| v0.22.0 | 首次写入固定长度，微型状态内联和页内分配，跨机登记校验。 |
| v0.21.0 | 单线程消息与定时器调度，首次 PUB 和 SET 按载荷自动初始化。 |
| v0.20.0 | 多级多跳组网验收，56 个 daemon、12 万个跨机源名称和 180768 条投递关系。 |
| v0.19.0 | 增量订阅、批量登记、多帧调度和已确认的远端节点数查询。 |
| v0.18.0 | 按需跨机登记，独立收发配额与源内编号，双向多目标 SET。 |
| v0.17.0 | 分档小载荷、分段扩展映射、按变更组轮询，单通配匹配两万条。 |
| v0.16.0 | 动态连接引用表、客户端名称哈希、单通配订阅一万项。 |
| v0.15.0 | 扩展至 255 条网络路由，分页确认订阅，支持回收空闲动态编号和共享区域。 |
| v0.14.0 | 按 topic 调度，支持优先级、目标最低频率、最大年龄和动态聚合窗口。 |
| v0.13.0 | 支持对等准入、UDP 邻居动态加入和分区合并。 |
| v0.12.0 | 按拓扑自动多跳转发，跨路径保留端到端确认，支持只配置邻居地址。 |
| v0.11.0 | 自动发现双向链路、传播拓扑、计算最小代价路径，供观测使用。 |
| v0.10.0 | 小样本紧凑聚合、指定单中继切换、路径探测与 PUB、SET 共用带宽。 |
| v0.9.1 | 按 topic 确认订阅起点，隔离断连与配额故障，回收自动映射，补充回调元数据。 |
| v0.9.0 | 虚拟双机验证按需登记、丢包恢复和回显，多目标共用快照，迟轮询独立保留起点。 |
| v0.8.3 | 远端 SET 无有效回执时有限重试，持续队满仍背压，迟到包失效实验。 |
| v0.8.2 | 准入失效撤销路由代际，拒绝迟到的 SET，验证源节点重启后反序登记。 |
| v0.8.1 | 缓存共享区域和目标位图，验证 64 个满帧路由轮转及退订。 |
| v0.8.0 | 按 export 规则在初始化时登记完整名称，跨节点自动映射，保留静态表。 |
| v0.7.5 | 精确订阅自动发现，发布者按完整名称准备区域，订阅者无需指定容量。 |
| v0.7.4 | `plx_subscribe` 支持 `*`，自动发现并映射具体 topic。普通发布与 SET 均支持本机和跨节点通配订阅。 |
| v0.7.3 | 支持任意上线顺序和单方进程重启。SET 使用独立共享槽，空订阅立即完成。跨机登记确认，订阅只接收新值。 |
| v0.7.2 | SET 写前等待，提交即返回。新增 `plx_set_wait`、多写者仲裁和远端队满重试。 |
| v0.7.1 | 增加 `plx_set`、逐订阅确认、远端接管队列和丢包重传。本机协议升至 v16。 |
| v0.7.0 | 传播订阅并同步最新小样本，支持聚合、限频、年龄估算与静态值修复。增加可选 DPDK 后端。 |
| v0.6.0 | 唯一应答者按域掩码准入，分发成员视图，租约到期撤销授权。 |
| v0.5.0 | 静态 UDP 端点、HELLO / WELCOME 握手、双向探活、超时与重连。 |
| v0.4.0 | 共享内存升至 v15，分离通知表与数据区，增加大对象、配额和稳定快照。 |
| v0.3.1 | 协议 v13 引入固定 4 槽 SeqLock 池与 `ctrl` 单原子控制字，支持默认直唤和可选合并唤醒；协议 v14 只保留发布者直唤与断连兜底唤醒。 |
| v0.3.0 | 协议 v12：no-slot 架构，移除共享订阅槽与读游标，改为每 topic 256-bit 等待位图、独立 `doorbell`、`futex_waitv`（`CLOCK_MONOTONIC`）与写者断连回收 |
| v0.2.0 | 协议 v6：引入 daemon 合并通知面、topic 级门铃与四模式通知配置 |
| v0.1.x | 收敛为单一共享内存数据面，实现多订阅、最新值语义、进程级长连接、topic 引用计数、空闲区域复用与 perf 工具适配 |

各阶段的提交和测试见[逐版验证](doc/verification.md#逐版验证)。当前范围与限制见 [已知限制](doc/known-limitations.md)。路线图中的全尺寸 DATA 分片和多写者跨机状态合并仍在后续阶段。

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
│   ├── daemon/           本机分配器、断连回收、网络控制面与同步线程
│   └── pmd/              可选 DPDK 端口实现
├── demo/
│   ├── procTX/           初始化 topic 并发布
│   ├── pair/             双机回显与 RTT 示例
│   └── procRX/           直接订阅并校验
├── script/               双进程 + daemon 演示脚本
├── tests/                确定性回归测试与一键入口（run_regress.sh）
├── perf/                 多 topic / 多进程组压测工具
└── doc/                  设计、API、开发指南、验证记录、CI 清单与已知限制
```

## 公共接口

常用入口是 `plx_open`、`plx_sub`、`plx_timer`、`plx_run`、`plx_pub` 和 `plx_set`。下面的片段假定已定义消息回调 `on_info` 和定时回调 `heartbeat`。

```c
plx_ctx_t *ctx = plx_open(NULL);
if (!ctx) {
    return 1;
}
int ok = plx_sub(ctx, "node-info/*", on_info, ctx) > 0 &&
         plx_timer(ctx, 1000, heartbeat, NULL) > 0 &&
         plx_run(ctx) == PLX_OK;
plx_close(ctx);
return ok ? 0 : 1;
```

`plx_run` 在调用线程串行处理消息和定时器。回调可发 PUB、尝试 `plx_set(..., 0)` 或用 `plx_stop(ctx)` 结束本轮。`plx_delay` 提供单次延时。已有主循环仍可使用 `plx_subscribe` 和 `plx_poll`。见[完整示例与回调约束](doc/api-usage.md#事件循环)。

`node-info/*` 只匹配带斜杠的后缀。`node-info*` 还包括 `node-info` 和 `node-info2`。跨机使用相同写法，可以配置 `export 1 node-info/*` 在初始化时登记完整名称，详见[跨机路由](doc/two-node.md#初始化时登记路由)。

直接 `plx_pub` 或 `plx_set` 创建的 topic 以首条长度为准，后续两种写入必须严格等长。4 B 位状态可传 `sizeof(uint32_t)`，4 KiB 页上可放 8 个这样的 topic。变长字符串可在首次发布前用 `plx_topic_init_small` 或 `plx_topic_init` 指定上限。首次映射和跨机登记可能等待，周期敏感的任务可在进入循环前准备好写入区域。详见[容量选择](doc/api-usage.md#首次写入和容量选择)。

## 构建

```sh
make clean && make debug
```

产物：

```text
build/lib/libplexus.so.0.33.0   # 版本化库文件
build/lib/libplexus.so.0       # SONAME 链接
build/lib/libplexus.so         # 开发链接
build/bin/plexusd
build/bin/procTX               # Debug
build/bin/procRX               # Debug
build/bin/plxsync              # 双机示例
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
python3 tests/cluster.py       # 进程隔离的网络与内存测试
python3 tests/cluster.py --wildcard  # 单独复验本机及跨节点通配订阅
python3 tests/capacity.py      # 分页登记、路由回收、同名重建
sh tests/run_regress.sh        # 32 项本机检查（含 150 进程扇出与断连回收）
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
| [shared-memory-design.md](doc/shared-memory-design.md) | 协议 v29 全局 arena、4 槽 SeqLock 与通知设计 |
| [runtime-flow.md](doc/runtime-flow.md) | 控制面、订阅/发布/轮询与唤醒的运行时流程 |
| [api-usage.md](doc/api-usage.md) | 公共 API、错误码、容量参数与完整示例 |
| [development-guide.md](doc/development-guide.md) | 模块分层、约束、构建验证与调试边界 |
| [coding-standards.md](doc/coding-standards.md) | C89 风格代码规范与审查清单 |
| [known-limitations.md](doc/known-limitations.md) | 当前版本已知限制与验证边界 |
| [ci-checklist.md](doc/ci-checklist.md) | 正式 CI 验收项与通过标准 |
| [verification.md](doc/verification.md) | v0.33.0 实测结果与历史版本验证摘要 |
| [feature-list.md](doc/feature-list.md) | v0.7 ~ v1.0.0 增量规划 |

## 验证说明

GitHub Action 仅在 commit message 第二行起出现独立行 `action: debug`（或手动触发）时运行，
覆盖严格 Debug 和独立 Release 构建、demo、perf 构建、UTF-8 检查、本机回归和 UDP 多进程测试。DPDK 虚拟端口单独测试。结果与边界见 [验证记录](doc/verification.md)。
