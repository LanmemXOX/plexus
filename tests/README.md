# 回归测试

`PLX_BUILD=release-build python3 -Bu tests/footprint.py --mib 64 --rounds 51` 在 systemd 用户级 cgroup v2 下测量原生收发、页表和峰值，关闭交换。加 `--dense` 对照独立的固定目录实验程序。可用 `--mib 0` 跳过 systemd 和内存限制，仅做收发验证。详见[测量条件](../doc/scale.md#v0330-受限内存实验)。

`PLX_BUILD=release-build python3 -Bu tests/fabric.py --tiny` 在 11 个回环节点上检查 4 B 状态和命令。加 `--full` 扩至 56 个节点、12 万个名称，验证发布端与镜像端的数据区页数、纯中继不建数据区、全量和热点投递。去掉 `--tiny` 使用带时间戳和校验字段的 32 B 消息。详见[大规模收发](../doc/scale.md)。

`python3 -Bu tests/demand.py` 覆盖按需模式的多源投递、同名订阅去重、带宽调度和重叠订阅者重启。运行 `make -j4 release BUILD_DIR=release-build` 后用 `PLX_BUILD=release-build python3 -Bu tests/memory.py` 复验 2 万个 4 B 自动定长状态。加 `--full` 可检查 65536 个名称、下标边界、超限处理和最后一项 SET。读取 Linux 的 `smaps_rollup`，输出的 `per_process` 依次对应 daemon、发布端、订阅端，每行各项依次为 PSS、匿名页、共享内存页和文件页的 KiB 数。`arena` 和 `meta` 为文件实占字节数。测量方法与多跳试验见[大规模收发](../doc/scale.md)。

`make check` 运行 UTF-8 检查、demo、下列本机测试与 `tests/cluster.py` 的网络和内存用例。网络脚本分别启动独立 daemon 和应用进程，同机模拟静态双节点和三节点。保留各版的帧头校验、断链重连和域准入测试，详见[逐版验证](../doc/verification.md#逐版验证)。传入 `--memif` 并指定 `PLX_BUILD=build-dpdk` 可以使用 DPDK 虚拟端口运行双向测试和 `plxsync`。详见[双机指南](../doc/two-node.md)。

`python3 tests/mesh.py` 验证[拓扑发现](../doc/mesh.md)，覆盖六节点路径变化、单向断链、通告重放、七节点跨路径重试、十节点链路分区和中继重启。`--memif` 复验双端自动模式。另见[隔离网络实验](../doc/mesh-lab.md)。

`python3 tests/flow.py` 用回环 UDP 拦截各条物理边，验证 64 个小样本的紧凑批次、畸形帧整体拒绝、直连断开与恢复、备用路径冷启动、跨路径 SET 回执与去重、全断网后重入、低带宽和仅丢数据时降频。用 `PLX_BUILD=build-dpdk python3 tests/flow.py --memif` 运行双端紧凑格式与限速用例。详见[实验方法](../doc/flow.md)。

`python3 tests/cluster.py --set` 可单独复验 [SET](../doc/set.md)。测试覆盖暂停 daemon 后非阻塞提交、同名订阅、回调暂停、写入竞争、等待超时、队满重试、订阅退出、三节点转发、丢包重试和去重。`--memif --set` 运行双节点接管与重启用例。

`python3 tests/cluster.py --wildcard` 验证空匹配登记、动态加入、跨斜杠与多星号、精确与通配重叠、独立 SET 确认、大对象、批量与配额、重启和三节点多源。`PLX_BUILD=build-dpdk python3 tests/cluster.py --memif --wildcard` 复验双节点路径。

`python3 tests/cluster.py --lifecycle` 单独验证本机与 UDP 的发布方先启动、订阅方先启动和双方分别重启。`PLX_BUILD=build-dpdk python3 tests/cluster.py --memif --lifecycle` 复验虚拟网口的应用进程时序。首次写入前不轮询日志、不额外等待。UDP 还会重启源或目标 daemon，并在完整测试中注入旧消息和丢失的登记回执。

```sh
sh tests/run_regress.sh      # 任一用例失败时以非零状态退出
```

`tests/Makefile` 会构建一份**仅测试使用**的库（定义 `PLX_TEST_HOOKS`），暴露写者停顿钩子
`plx_test_hook(stage, position)`，用于确定性地构造多写者时序；正式构建不定义该宏，钩子在编译期消失。

| 用例 | 覆盖 |
| --- | --- |
| `regress_mesh` | 内存模拟 64 个节点，生产探测、通告与转发代码完成双向 63 跳、分区与恢复 |
| `regress_baseline` | 公开类型与错误码、内部布局、256 B 发布和快照、单进程吞吐与 p99、PSS 与 arena 实占 |
| `regress_writers reserved_pause` | 写者占槽后暂停，其他写者绕开该槽继续发布；恢复后不得覆盖新数据 |
| `regress_writers out_of_order` | 槽位 SeqLock 变偶后暂停的写者晚完成，仅 `version > active_ver` 时推进 `active_idx`，读者保持较新版本 |
| `regress_writers kill_writer` | 独占槽位期间 `SIGKILL`，daemon 断连回收槽归属后连续发布全部成功 |
| `regress_writers lengths` | 0/1/7/8/9/63/64/4095/4096 字节载荷的完整性与长度 |
| `regress_writers last_sample` | 3 个暂停写者占满非 active 槽后 `plx_pub` 有界返回 `PLX_ERR_BUSY`，active 槽最新值仍可读；回收后恢复 |
| `regress_writers leak_advance` | 槽位偶数 `seq` 提交完成但未切换 `active_idx` 就被杀，daemon 必须补推进，消息不泄漏 |
| `regress_writers subscribe_pending` | 写者在槽写完但未切换 active 时开始订阅，订阅不读此前已发布值，写者继续提交后必须收到新值 |
| `regress_writers unpublished_reuse` | 读者选取旧 active 后被暂停；该槽复用写完但未再次成为 active，读者仍只交付已提交样本 |
| `regress_writers half_written` | 占槽后被杀，奇数 `seq` 半写槽绝不能被提升为 active |
| `regress_writers wake_fallback` | 切换 `active_idx` 后、通知前被杀，断连兜底唤醒仍让等待者收到消息 |
| `regress_waiters waiters` | 断连清位、混合存活/死亡、连接 ID 复用后仍能收到发布、发布者存活时残留归零 |
| `regress_waiters dual` | 双 topic 各自置位（阻塞时两个 topic 的 `waiters` 都为 1），仅发布非首个 topic 立即唤醒，全部归零 |
| `regress_waiters disconnect_dual` | 一个连接同时在两个 topic 登记等待后被杀；验证两处等待位均清零，且该连接独占的第三个 topic 能以不同区域大小重新申请 |
| `regress_waiters reentry` | 回调内重入 `plx_poll` 被拒绝（`PLX_ERR_BUSY`） |
| `regress_waiters concurrent` | 并发 `plx_poll` 被拒绝，且不撤销另一个阻塞 poll 的唤醒 |
| `regress_notify missed_wake` | 读者停在 pre-wait、写者死在“已推进未通知”，daemon 处理完断连后放行读者，无后续发布也必须收到，且 `publishes` 不虚增 |
| `regress_notify no_topic` | 无订阅时 `plx_poll` 返回 `PLX_ERR_INVAL`；未初始化 topic 的订阅/发布返回 `PLX_ERR_NOTFOUND` |
| `regress_notify business_error` | 经 daemon 拒绝另一个客户端的大小冲突，仍能在同一连接重试并成功收发 |
| `regress_notify topic_registration` | 通过控制 socket 填满单连接的 topic 限额，检查重复登记仍幂等，新登记被拒绝，断连后可重新注册 |
| `regress_notify timeout` | 300 ms 超时返回 0；超时和后续成功交付均不残留等待位 |
| `regress_notify poll_return` | 已交付一条后 `plx_poll(-1)` 必须立即返回，不得继续阻塞 |
| `regress_notify slow_resubscribe` | 慢读绕环取最新完整值；退订重订不读历史；新发布仍可收到 |
| `regress_notify subscription_siblings` | 同 topic 的多个订阅游标独立；退订仅移除指定 ID，新订阅跳过已发布值，其余订阅还能收到新值 |
| `regress_notify singleton` | 第二个 daemon 拒绝启动，保留第一个实例的锁 inode，且新客户端仍能收发 |
| `regress_notify direct_waiter` | 在两次直唤之间登记读者，验证第一次唤醒后读者仍能被下一次发布唤醒，并检查 `notifications` 与 `wakes` 同值 |
| `regress_fanout` | `FANOUT_N`（默认 150）个独立订阅进程同步就绪，发布最终序号后每个进程实际收到、完整性校验通过，且 `final_seq` 与发布者一致 |
| `reclaim_stat` | 检查 daemon 日志中的 `reclaimed_slots`，确认崩溃写者的槽归属确实被回收 |

共 27 项检查，使用当前协议的直唤路径，并覆盖 daemon 断连兜底。`FANOUT_N` 可在 1..255 范围内指定，需为发布者预留一条连接。

扇出阶段会校验每个订阅进程的 `final_seq` 与发布者一致、非空、完整性无错，
任一订阅进程非零退出、daemon 中途退出或 `FANOUT_N` 非法都会让脚本以非零状态结束。
产物位于 `tests/build/`，由 `make -C tests clean` 清理，不属于提交内容。

新增 `regress_segments`，默认 320 个独立上下文订阅一个 topic，验证多个位图区段、重叠 SET 确认和退订后稀疏成员。可在单独的本机 daemon 实例下运行 `tests/build/bin/regress_segments 1024`。

协议 v26 每个 topic 固定 4 槽 SeqLock 池，头部 128 B，每槽 4160 B。另有 4100 B 的独立 SET 槽。最小申请仍为 17088 B，4 KiB 页上实际至少分配 24576 B。`regress_writers` 保留 20480 B 的申请值，验证旧调用方仍可使用。

带 sanitizer 运行时（构建与运行使用同一组环境变量，避免脚本内 clean 后重编成默认配置）：

```sh
CFLAGS='-std=c11 -O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer' \
LDFLAGS='-fsanitize=address,undefined' \
UBSAN_OPTIONS=halt_on_error=1 ASAN_OPTIONS=detect_leaks=1 \
FANOUT_N=8 sh tests/run_regress.sh
```

构建日志保留在 `tests/build.log`；可用 `ldd tests/build/bin/regress_notify | grep -E 'asan|ubsan'`
确认 sanitizer 已链接。

## 虚拟网络与路由

执行 `sh script/verify_virtual.sh udp` 或 `sh script/verify_virtual.sh memif`。后者需要 DPDK 开发环境、memif PMD 和两个可用逻辑 CPU。使用 `all` 依次执行两种后端。无需配置物理接口。单独复验名称登记可用 `python3 tests/cluster.py --routing`。

两种后端均运行不同编号顺序、首条 SET、延迟首次 poll、精确和通配订阅、动态回显与队满背压。UDP 还验证 64 个满帧名称的公平轮转、三节点快照共享、重启后反序占用编号、仅准入失效、持续丢失回执和消息、路由登记丢失以及一万次连续写入无重复登记。
