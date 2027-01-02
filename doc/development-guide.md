# Plexus v0.32.0 开发指南

## 1. 当前目标

普通发布通过本机共享内存收发，确认消息经 daemon 排队。可选网络线程通过独立上下文读源 topic、写镜像。参见[双机实验指南](two-node.md)和[本机 v29](shared-memory-design.md)。

`plexusd --config 文件路径` 通过 `link.c` 读取[启动配置](two-node.md#启动配置)，`main.c` 在创建资源前合并命令行参数。仅在启用网络时把验证后的配置交给 `plxd_net_start`。网络线程不再重复读文件。

## 2. 分层

### `src/lib/plexus.c`

负责公共参数校验、订阅状态和后端分发。不包含共享内存偏移、ring 操作或 daemon 通信。

### `src/lib/loop.c`

维护上下文内按单调时钟截止时间排序的定时器。`plx_run` 与 `plx_poll` 互斥并共用门铃等待路径。纯定时任务使用绝对时间睡眠。消息和定时器按批交替，停止请求在当前回调以及必要的 SET 确认完成后生效。

### `src/lib/backend_shm.c`

文件名与实现一致，负责：

- topic_init 控制请求；
- 通过控制连接接收描述符，缓存数据区、meta 和可选大对象映射；
- 固定 4 槽 SeqLock 抢占/发布、`direct` 直唤与读取；
- 本地订阅游标绑定、futex 等待/唤醒；
- 本地映射清理。

### `src/lib/set.c` 和 `src/daemon/set.c`

前者处理订阅登记、读取、回执、共享 SET 槽写入、非阻塞控制记录与写前等待。后者持有订阅槽和待确认队列。网络线程处理远端接管、重传与去重，回调始终由业务进程执行。详见 [SET 设计](set.md)。

### `src/lib/shm_protocol.h`

daemon 和 lib 唯一的共享布局与控制协议来源。修改结构时必须同步提升协议版本，并检查对齐、容量和溢出。

### `src/daemon/main.c`

唯一全局 arena 分配者：

- 单例锁；
- 创建并按页扩展 POSIX shm；
- 保存每个 topic 的固定偏移、区域大小、原始 `max_size` 和容量；
- 初始化新 ring 元数据；
- 通过 SEQPACKET 控制 socket 处理进程级长连接；
- 维护 topic 引用计数，连接关闭时清等待位、回收槽、兜底唤醒，再释放引用并在归零后逻辑销毁记录。

### `src/daemon/network.c`、`flow.c`、`link.c`、`src/pmd/dpdk.c`

`mesh.c` 在心跳时按双向链路状态计算路径，见[多跳转发](mesh.md)。`flow.c` 在心跳时维护每个目标的下一跳和发送预算。转发使用原始会话信息，只有最终目标才能消费业务帧。见[路径与调度](flow.md)。工作线程持有静态配置、会话和发送游标。UDP 与 PMD 共享相同的 wire 编解码。网络线程在初始化时绑定静态配置和 export 规则登记的具体 topic。`plx_snapshot` 与 `plx_poll` 复用 `plx_read_latest` 校验逻辑。

## 3. 必守约束

1. `plx_pub` 写入限于所分配的 ring 与对应大对象段；
2. 发布时复用缓存，未命中时以完整名称查找或创建。可用 `plx_topic_init` 预分配。精确和通配订阅通过 `plx_sub` 自动发现映射。
3. 首次 `max_size` 决定固定区域，不能通过重复 init 扩容；
4. `plx_pub` 热路径不得 `shm_open`、`mmap` 或向 daemon 发消息；
5. ring 元数据只能由 daemon 初始化一次，重复 init 不得重置 `ctrl` / `pub_seq` 或消息；
6. 公共层不得重新引入传输类型或第二套数据面；
7. 保持 `inc/plexus/plexus.h` 之外的后端结构为非公开实现；
8. 遵守 `doc/coding-standards.md`。

## 4. 构建

```sh
make clean && make debug
```

不需要链接 liburing；共享实现使用 POSIX shm、mmap、futex 和 C11 原子操作。
源码风格遵循 [编码规范](coding-standards.md)：局部变量在函数开头集中声明，采用单一出口和
`goto` 统一清理，按 C89 风格执行，不采用 C11 允许的语句间混合声明。构建工具链使用 C11，
是因为共享 ring 依赖 `<stdatomic.h>`、`_Atomic`、`_Alignas` 和 `_Static_assert`。

## 5. 基本功能验证

```sh
sh script/run_demo.sh
```

脚本顺序：

1. 启动 daemon，等待 `arena ready`；
2. RX 以 64 KiB 初始化 `demo.basic` 和 `demo.second`，并在单个上下文中订阅两个 topic；
3. TX 以相同大小幂等初始化并分别发布 `hello` 和 `world`；
4. RX 在 `plx_poll` 回调校验 topic、长度和内容；
5. 清理 RX 和 daemon。

压测冒烟：

```sh
make -C perf
perf/script/run_perf.sh --no-build --topics-per-group 2 --rate 20000 \
    --size 256 --duration 1 --repeat 1 --warmup-ms 100
perf/script/run_topology.sh --no-build --cpus 0 --writers 1 \
    --subscribers 1 --topics 1 --rate 5000 --size 256 --duration 1 \
    --repeat 1 --warmup-ms 100
```

建议后续在 Linux 增加：

- 未 init、不同 max_size、最小/非页对齐大小；
- 两个进程交错 init，确认不重置 ring；
- 多 topic 偏移不重叠；
- 多发布者、多订阅者、慢订阅者；
- daemon 重复启动和异常退出；
- 静态/动态内存检查和故障注入。

正式 CI 的必测项、扩容边界值和通过标准见 [CI 验收清单](ci-checklist.md)。

## 6. 调试边界

控制面问题检查：

- `/tmp/plx-<uid>-daemon-v29.sock` 是否存在且 daemon 正常运行；
- 控制请求/响应 magic、版本和结构大小；
- arena 文件大小是否覆盖响应区域。

数据面问题检查：

- topic 映射偏移和容量；
- `ctrl` 中的提交版本和槽号、独立的 `owner[0..3]` 与槽位 `seq` 和其中的 `version = seq >> 1`（协议 v29 固定 4 槽 SeqLock）；
- 本地订阅游标与 `pub_seq` / 槽位 `version` 的关系（共享内存不保存订阅游标）；
- 等待位图、`doorbell` 与 futex 返回值，等待中的订阅者不应产生忙循环。

## 7. 后续工作

先完成功能与并发回归，再评估 NUMA/huge page、崩溃恢复和碎片整理。eBPF/DPDK 只作为未来网络或可观测性参考，不进入本版本的本机共享 ring。

后续版本的功能拆分、节点间建联和节点间通信计划见 [Feature List](feature-list.md)。

当前已知限制见 [known-limitations.md](known-limitations.md)，完整布局见 [shared-memory-design.md](shared-memory-design.md)。
