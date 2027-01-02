# 验证记录

## 逐版验证

每个版本可单独检出构建。请使用干净的工作目录，跨版本切换时重启 daemon 和客户端。v0.3.1 的编码迁移保留 v14 布局，v0.4.0 至 v0.7.0 使用 v15，v0.7.1 使用 v16，v0.7.2 使用 v17，v0.7.3 使用 v18 和网络协议 v2，v0.7.4 至 v0.8.3 使用 v19，v0.9.0 使用 v20，v0.9.1 至 v0.16.0 使用本机 v21，v0.17.0 至 v0.21.0 使用本机 v22，v0.22.0 至 v0.23.0 使用本机 v23，v0.24.0 至 v0.26.0 分别使用本机 v24、v25 和 v26，v0.27.0 至 v0.30.0 使用本机 v27，v0.31.0 使用本机 v28，v0.32.0 至 v0.33.0 使用本机 v29。这些版本均使用网络 v3，仍需按登记格式整组升级。网络协议 v2 在导出规则模式增加登记帧和已安装位图。各版按当时的接口语义验证。

| 版本 | 提交 | 本版新增验证 | GitHub Actions |
| --- | --- | --- | --- |
| v0.3.1 | [05d8837](https://github.com/LanmemXOX/plexus/commit/05d8837a34034d3a693d5ac3fc0083d1ef8cb5e8) | UTF-8、demo、perf 构建和原有 27 项本机回归 | [通过](https://github.com/LanmemXOX/plexus/actions/runs/52700029322) |
| v0.4.0 | [a627e55](https://github.com/LanmemXOX/plexus/commit/a627e551f6abe56763a63274ff7c5cc3c7e77cc4) | 独立 Release 构建、性能冒烟、第 1537 个 topic、配额和大对象回调 | [通过](https://github.com/LanmemXOX/plexus/actions/runs/52714157986) |
| v0.5.0 | [cb4ff7f](https://github.com/LanmemXOX/plexus/commit/cb4ff7f71e8dfbd1ace88c4f3b76a9b9489e86e6) | 独立 UDP 对端检查版本与会话，两个 daemon 断链后重连 | [通过](https://github.com/LanmemXOX/plexus/actions/runs/52714762882) |
| v0.6.0 | [2111603](https://github.com/LanmemXOX/plexus/commit/21116032a77f8b6f64a4a20ee5d7c7bd05c5869c) | 三节点掩码交集、拒绝及重入、暂停应答者后撤权与恢复 | [通过](https://github.com/LanmemXOX/plexus/actions/runs/52714891522) |
| v0.7.0 | [8c3ab25](https://github.com/LanmemXOX/plexus/commit/8c3ab257b7a6c18f8dc4b48b761f433013f5d280) | 双向订阅、聚合限频、样本年龄、失联及重启恢复、故障注入、双机示例 | [通过](https://github.com/LanmemXOX/plexus/actions/runs/52715230595) |
| v0.7.1 | [d81be39](https://github.com/LanmemXOX/plexus/commit/d81be392dfafe444f038877b4f69546c56a4d1a1) | 本机逐订阅回执、目标 daemon 接管、队列上限、三节点断链与重传去重 | [通过](https://github.com/LanmemXOX/plexus/actions/runs/52718964128) |
| v0.7.2 | [22664b1](https://github.com/LanmemXOX/plexus/commit/22664b12cda40d6f037db5567fc8782c46cf30dd) | SET 写前等待、非阻塞提交、末条确认、超时隔离和远端队满重试 | [通过](https://github.com/LanmemXOX/plexus/actions/runs/52722364501) |
| v0.7.3 | [5b69b9f](https://github.com/LanmemXOX/plexus/commit/5b69b9f5f2ac931c6d52338bfea80b0dae052aea) | 双方上线顺序、独立重启、空订阅写入、仅回调新值、登记回执与延迟消息 | [通过](https://github.com/LanmemXOX/plexus/actions/runs/52878832492) |
| v0.7.4 | [888deb9](https://github.com/LanmemXOX/plexus/commit/888deb96b0ba4912cee28f90db1773ae987a11cb) | 通配订阅、193 个匹配项、空订阅发现、独立确认、跨节点多源和重启 | [通过](https://github.com/LanmemXOX/plexus/actions/runs/52882104498) |
| v0.7.5 | [9707ba8](https://github.com/LanmemXOX/plexus/commit/9707ba8a0edb297187ed201b04b78894da1a3d1a) | 精确订阅自动发现，发布者按完整名称准备区域，订阅者无需指定容量。 | [通过](https://github.com/LanmemXOX/plexus/actions/runs/52911896630) |
| v0.8.0 | [2da4caf](https://github.com/LanmemXOX/plexus/commit/2da4caf117234db7c557d38ce76f6c589e213490) | 按 export 规则在初始化时登记完整名称，跨节点自动映射，保留静态表。 | [通过](https://github.com/LanmemXOX/plexus/actions/runs/52912447400) |
| v0.8.1 | [ab19c9d](https://github.com/LanmemXOX/plexus/commit/ab19c9d9643651a0a202430f3330741fe6fbef8d) | 缓存共享区域和目标位图，验证 64 个满帧路由轮转及退订。 | [通过](https://github.com/LanmemXOX/plexus/actions/runs/52912622742) |
| v0.8.2 | [36a07bc](https://github.com/LanmemXOX/plexus/commit/36a07bc83d481c78924f05656fb1b869ead6338f) | 准入失效撤销路由代际，拒绝迟到的 SET，验证源节点重启后反序登记。 | [通过](https://github.com/LanmemXOX/plexus/actions/runs/52912810325) |
| v0.8.3 | [7e632ec](https://github.com/LanmemXOX/plexus/commit/7e632eca1c50401bc444b87bd232310f990bdf55) | 远端 SET 无有效回执时有限重试，持续队满仍背压，迟到包失效实验。 | [通过](https://github.com/LanmemXOX/plexus/actions/runs/52913412947) |
| v0.9.0 | [5984f38](https://github.com/LanmemXOX/plexus/commit/5984f382924646b007becb26db8942dbc3895aba) | 虚拟双机验证按需登记、丢包恢复和回显，多目标共用快照，迟轮询独立保留起点。 | [通过](https://github.com/LanmemXOX/plexus/actions/runs/52913800724) |
| v0.9.1 | [ce5c39a](https://github.com/LanmemXOX/plexus/commit/ce5c39a598921cdf932eeaa8539645d6ae95805b) | 按 topic 确认订阅起点，隔离断连与配额故障，回收自动映射，补充回调元数据。 | [通过](https://github.com/LanmemXOX/plexus/actions/runs/52954927770) |
| v0.10.0 | [b03b04d](https://github.com/LanmemXOX/plexus/commit/b03b04db8e97e51ff8004e0fda836a9961bf32bf) | [小样本聚合、三节点备用路径、带宽调度与丢包恢复](flow.md) | [通过](https://github.com/LanmemXOX/plexus/actions/runs/52965521141) |
| v0.11.0 | [47f5935](https://github.com/LanmemXOX/plexus/commit/47f593537ebfddbd0c632149df0fa933781a2ee4) | [自动发现双向链路、传播拓扑、计算最小代价路径，供观测使用。](mesh.md) | [通过](https://github.com/LanmemXOX/plexus/actions/runs/52968233544) |
| v0.12.0 | [f1b6528](https://github.com/LanmemXOX/plexus/commit/f1b6528e3eefa2cdc3da75d549363e5bca17d85f) | [按拓扑自动多跳转发，跨路径保留端到端确认，支持只配置邻居地址。](mesh.md) | [通过](https://github.com/LanmemXOX/plexus/actions/runs/52996794756) |
| v0.13.0 | [61efbfb](https://github.com/LanmemXOX/plexus/commit/61efbfbc43774f2babffda0655bb09cd2be4e7bf) | [支持对等准入、UDP 邻居动态加入和分区合并。](mesh.md) | [通过](https://github.com/LanmemXOX/plexus/actions/runs/53068366155) |
| v0.14.0 | [adc2b6b](https://github.com/LanmemXOX/plexus/commit/adc2b6bfa881a5fde1b5f4cd352fe9daf9bac643) | [按 topic 调度，支持优先级、目标最低频率、最大年龄和动态聚合窗口。](flow.md) | [通过](https://github.com/LanmemXOX/plexus/actions/runs/53068728614) |
| v0.15.0 | [4e258a7](https://github.com/LanmemXOX/plexus/commit/4e258a7d86c0bb7d52f430dbdd2fe2686d4971d4) | [扩展至 255 条网络路由，分页确认订阅，支持回收空闲动态编号和共享区域。](two-node.md#路由容量与回收) | [通过](https://github.com/LanmemXOX/plexus/actions/runs/53069953843) |
| v0.16.0 | [1bfa418](https://github.com/LanmemXOX/plexus/commit/1bfa4186018a83d43657f42f3693801b79127ce0) | [动态连接引用表、客户端名称哈希、单通配订阅一万项。](scale.md) | [通过](https://github.com/LanmemXOX/plexus/actions/runs/53074069624) |
| v0.17.0 | [53d3dbb](https://github.com/LanmemXOX/plexus/commit/53d3dbbbc43ddc0e2fb532f8db5ecdf925fb8d8c) | [分档小载荷、分段扩展映射、按变更组轮询，单通配匹配两万条。](scale.md) | [通过](https://github.com/LanmemXOX/plexus/actions/runs/53074795727) |
| v0.18.0 | [b8141eb](https://github.com/LanmemXOX/plexus/commit/b8141eb952b89c81d20b15aab9e13248afdfffb9) | [按需跨机登记，独立收发配额与源内编号，双向多目标 SET。](scale.md) | [通过](https://github.com/LanmemXOX/plexus/actions/runs/53100524465) |
| v0.19.0 | [18f0820](https://github.com/LanmemXOX/plexus/commit/18f08208f0f0ce9fb3007a8875e6eedd1a3ba825) | [增量订阅、批量登记、多帧调度和已确认的远端节点数查询。](scale.md) | [通过](https://github.com/LanmemXOX/plexus/actions/runs/53100969194) |
| v0.20.0 | [cabcf35](https://github.com/LanmemXOX/plexus/commit/cabcf352d1de4c4cd5cd827bf2b0fd08e8ac9e68) | [多级多跳组网验收，56 个 daemon、12 万个跨机源名称和 180768 条投递关系。](scale.md) | [通过](https://github.com/LanmemXOX/plexus/actions/runs/53102153423) |
| v0.21.0 | [bb122a2](https://github.com/LanmemXOX/plexus/commit/bb122a2492fe3993f523ed38b015ba2cbea01fbf) | [单线程消息与定时器调度，首次 PUB 和 SET 按载荷自动初始化。](api-usage.md#事件循环) | [通过](https://github.com/LanmemXOX/plexus/actions/runs/53111960784) |
| v0.22.0 | [21539ef](https://github.com/LanmemXOX/plexus/commit/21539ef03bb03304a4b7ad88be4c336a2704d519) | [首次写入固定长度，微型状态内联和页内分配，跨机登记校验。](scale.md) | [通过](https://github.com/LanmemXOX/plexus/actions/runs/53158654747) |
| v0.23.0 | [8e292d4](https://github.com/LanmemXOX/plexus/commit/8e292d489cdc824618103aa52e826c61394096e3) | [统一启动配置、入网开关、网口校验以及本机配额。](two-node.md#启动配置) | [重跑通过](https://github.com/LanmemXOX/plexus/actions/runs/53159339288/attempts/2) |
| v0.24.0 | [6a3d2ea](https://github.com/LanmemXOX/plexus/commit/6a3d2ea7c447c250702b5bc48bd11b2611213aac) | 共享名称池、目录代际校验和客户端引用 | [通过](https://github.com/LanmemXOX/plexus/actions/runs/53258748472) |
| v0.25.0 | [40282d9](https://github.com/LanmemXOX/plexus/commit/40282d939e638dbb2fb1da77696e0970909a15ac) | 256 B 微型状态与按需扩展 | [通过](https://github.com/LanmemXOX/plexus/actions/runs/53259156563) |
| v0.26.0 | [57342c6](https://github.com/LanmemXOX/plexus/commit/57342c6352714e51c73addece0a1c64da2602bf9) | 分段位图、连接表增长、稀疏退出和独立 SET 回执 | [通过](https://github.com/LanmemXOX/plexus/actions/runs/53259783176) |
| v0.27.0 | [6a3a7a9](https://github.com/LanmemXOX/plexus/commit/6a3a7a9a470643efcab23f0d34391dee574fab4c) | 本机直接唤醒与可选合并通知 | [通过](https://github.com/LanmemXOX/plexus/actions/runs/53260160698) |
| v0.28.0 | [d07ab5b](https://github.com/LanmemXOX/plexus/commit/d07ab5ba6293a4782cf673b8a7b45fa3d6872a56) | 同一节点 32 份登记合并，慢链路装包、独立 SET 与登记代次 | [通过](https://github.com/LanmemXOX/plexus/actions/runs/53260767135) |
| v0.29.0 | [1eeb4aa](https://github.com/LanmemXOX/plexus/commit/1eeb4aa1502b91d536e63475c4b437c1fd58fcb1) | 多源重叠订阅与进程内存测量 | [通过](https://github.com/LanmemXOX/plexus/actions/runs/53261393632) |
| v0.30.0 | [2fbd563](https://github.com/LanmemXOX/plexus/commit/2fbd5637491e103b407f0102e42041660b361909) | 共享订阅登记、进程内紧凑映射和末项 SET | [通过](https://github.com/LanmemXOX/plexus/actions/runs/53265139243) |
| v0.31.0 | [94ac9d6](https://github.com/LanmemXOX/plexus/commit/94ac9d600b3d14984f27f4aed27c014b29fc1ae4) | 64 B 目录项与按需路由回执区 | [通过](https://github.com/LanmemXOX/plexus/actions/runs/53292341850) |
| v0.32.0 | [b572694](https://github.com/LanmemXOX/plexus/commit/b572694e52a04a667f211132012d5a197f3de1de) | 192 B 四槽与 4 B 跨节点实验 | [通过](https://github.com/LanmemXOX/plexus/actions/runs/53293674050) |

v0.33.0 的[受限内存实验](scale.md#v0330-受限内存实验)区分了完整后端和独立静态布局原型。常规回归覆盖连续冲突、取消后查询、原容量重建、扩容、清空和满目录最后一项。CI 只对原型运行无内存上限的收发检查。

v0.32.0 [小状态四槽布局](scale.md#v0320-小状态四槽布局)验证写者占槽后被终止、完成槽提交后被终止、落后写者晚完成与反复绕环复用。满目录实验沿用 v0.30 的命令。

v0.31.0 [将共享目录缩至每项 64 B](scale.md#v0310-共享目录)，在 4 KiB 页的本机收发实验中增加共享元数据实占检查。

v0.30.0 [分步测量进程内开销](scale.md#v0300-进程内开销)，另在 65536 个定长状态上检查完整目录和最后一项的 SET 回执。

v0.29.0 将多源重叠订阅和接管后重启加入 `tests/demand.py`，并通过 `tests/memory.py` 测量原生收发进程。见[内存、回环链路和大规模复测数据](scale.md#v0290-混合订阅和内存复测)。本轮 v0.26.0 另测了单进程 1024 个订阅上下文和一个发布上下文，覆盖 64 位分段边界、多个订阅 ID 和退出后的稀疏确认。日常回归使用 320 个订阅上下文，另保留 150 进程的并发测试。

v0.23.0 首轮在六节点拓扑测试中遇到 UDP 端口占用。原测试在分配端口后立即释放，模拟链路可能抢占节点的端口。测试现保留每个节点的套接字直到对应 daemon 启动前，独立模拟对端和网络关闭测试直接使用预留套接字。实际程序仍独立绑定端口，其他进程仍可能在交接时竞争。

工作流名称为 Debug Build。检查具体提交时，确认构建和回归步骤均已执行。DPDK 的 memif 验证在本地独立运行，物理网口仍待双机实测。

## v0.9.1 评审核查

`sh tests/run_regress.sh` 使用独立测试构建，`python3 tests/cluster.py --review` 在回环网络验证异常路径。下表区分在 v0.9.0 上复现的故障与通过代码检查确认的边界。使用测试进程模拟故障，不操作管理网口。

| 报告项 | 结论与验证 |
| --- | --- |
| BUG-01 | 确认入口缺少局部保护。正常登记链路还会校验归属和已绑定的兴趣集合，未证实正常报文必然引发竞争。统一加锁并校验编号，用未绑定、边界及旧回执测试。 |
| BUG-02 | 在 v0.9.0 暂扣 Y 的登记回执、发布 Y、再订阅 X 后复现漏收。v3 中每条路由独立确认起点，旧值不回调，登记后的值仍可见。 |
| BUG-03 | 在 v0.9.0 强制退出 daemon，SET 发送失败后旧上下文仍可继续写。现在关闭损坏的控制连接，旧上下文失效。 |
| BUG-04 | 在 v0.9.0 复现离线第三节点导致连续初始化各等一个租约，以及网络连接配额导致 daemon 退出。新增离线、低配额和对端满表测试。满表仍受 64 路限制，OFFER 按编号退避。 |
| BUG-05 | 主线程退出时可能等工作线程的本机控制请求超时。用测试链接器包装在回复前触发 SIGTERM，要求 1.5 秒内退出。 |
| BUG-06 | 本机 SET 占用写入权时需要延迟更新成员关系。缓存最新有效 FILTER 并重试。测试直接验证提交保留窗口，并向控制回复注入 EINTR 和 EAGAIN，验证延迟回复。 |
| BUG-07 | 显式初始化保留映射是既有约定，自动映射的长期配额占用可复现。测试覆盖重叠订阅、自动释放与显式保留。映射失败关闭控制连接，扩展绑定先完成分配再获取引用。 |

跨机测试还覆盖不同顺序的 export 规则、回调版本和来源信息。`--review` 可配合 `PLX_DAEMON` 单独验证开启 ASan/UBSan 或 TSan 的 daemon。进程间共享内存的一致性仍需专门的时序测试。

## v0.9.0 虚拟协议实验

运行 `sh script/verify_virtual.sh all`。UDP 回环与 DPDK memif 都使用两套 daemon、独立的业务进程和按导出规则建立的路由。两端到达最终序号 10000。中间状态可以被更新覆盖。UDP 中继暂扣 OFFER，恢复并确认路由后连续写入 10000 次，校验末尾源版本且未看到新的 OFFER 或内嵌名称。三节点测试检查相同源样本复用、不同发布源和独立投递。未接管物理网卡。

v0.8.3 的[首次检查](https://github.com/LanmemXOX/plexus/actions/runs/52913047620)在短时丢包恢复用例失败。随后改用中继观察到的重复回执推进测试。确认窗口和持续丢包的失败断言保持不变。

## v0.7.4 通配订阅 · v19

`python3 tests/cluster.py --wildcard` 覆盖本机、回环 UDP 双节点和三节点。单独验证 193 个匹配项、订阅重叠与配额错误，使用 UBSan 构建和启用 AddressSanitizer 的 daemon 复验。DPDK memif 双节点复验同时收取本机和远端 PUB、SET，退订、重新登记及新值过滤。详见[用例说明](../tests/README.md)。

## v0.7.3 上线与重启 · v18

`python3 tests/cluster.py --lifecycle` 用独立进程验证两种启动顺序、发布进程和订阅进程分别重启。UDP 还模拟源或目标节点的 daemon 重启。新注册后直接写入，不等额外心跳。用 `--set` 增测无订阅时暂停 daemon 核对共享槽的 4096 B、丢失 FILTER_ACK、延迟 SET 经过一次订阅者替换且有另一订阅存活。UBSan 构建复验 `--set`。DPDK memif 使用 `--memif --set` 复验进程时序和接管队列。说明见[双机指南](two-node.md#上线与重启)。

## v0.7.2 写前等待 · v17

`python3 tests/cluster.py --set` 暂停源 daemon 后验证首次写入立即成功，暂停回调后验证第二条写入等待，超时不覆盖也不撤回第一条。另测发布后关闭、同 topic 双写者、连续交接、自订阅、远端队满后恢复、丢包重试和回执去重。UBSan 构建和 DPDK memif 接管用例在本机单独运行。接口语义见[写前等待](set.md)。

## v0.7.1 确认投递 · v16

本机多进程运行 `python3 tests/cluster.py --set`，验证本机回调未返回时发布者继续等待、目标 daemon 接管后远端应用可以稍后轮询、连续 16 条入队与第 17 条拒绝、超时旧回执隔离、丢失 SET 与回执后的重传、断链撤销和三节点重连。独立的 UBSan 构建通过同组测试。DPDK `memif` 虚拟端口通过双向建链和 SET 接管测试。详见[接口与边界](set.md)。

## v0.7.0 实验版 · v15

本地 Linux x86-64，GCC 15.2，Python 3.14，4 vCPU 虚拟机。下列数字取自原始的同机独立进程实验。命令和前提见 [CI 清单](ci-checklist.md) 与[双机指南](two-node.md)。

- 严格 debug、release、perf 构建和 `make check` 通过。28 项本机检查包含原来的 27 项和新增性能冒烟。150 个独立订阅者最终序号全部相同。
- 256 B 单进程发布加快照 100000 轮，约 896 万对/秒，p99 121 ns。数据 arena 占用 24576 B，客户端 PSS 增量 796 KiB，包含计时数组。这项检查没有进程间通知。
- UDP 双向、三节点成员变化、交集为空拒绝、隔离应答者、仅阻断授权、故意丢掉终值、乱序和旧会话、畸形聚合帧、崩溃重启、纯控制面兴趣传播与撤销通过。
- 大对象实际收发 2100000 B，回调期间连续写入 10 次后所读段仍有效。1537 个 topic 扩容后旧映射正常。额外申请 1073741825 B 的独立稀疏容量并读写 65536 B。没有实际写满 1 GiB。
- 另用 AddressSanitizer 和 UBSan 编译 daemon，复验双向、回显、三节点、故障注入、配额和大对象用例。应用进程使用普通构建。
- DPDK 25.11.3 使用临时目录中的依赖编译，net_memif0 服务端和客户端以禁用 PCI 的模式完成双向测试。未触碰实体端口。

`plxsync` 一轮示例，A 发布 10000 对 256 B 值。`sync 1000 200`，两种路径最终都收到序号 10000。数字用于确认测试可跑，UDP 是 debug 构建，PMD 是优化构建，并且轮询策略不同，不能直接比较性能。

| 路径 | A 发出 EXT 帧 | 记录数 | UDP 载荷字节 | A 收到的回显 | 已收到回显 RTT p50 / p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| UDP 回环 | 4739 | 9478 | 2900268 | 4638 | 2085.3 / 4062.4 µs |
| DPDK memif | 5363 | 10726 | 3282156 | 5210 | 1039.1 / 2155.7 µs |

按相同线格式分别发送这批记录，每条 336 B。该轮每帧装两条，数据报数量减少一半，UDP 载荷字节减少约 8.9%。此处是按照帧结构计算的对照。采样跳过的版本和控制帧另外统计。完整检查输出保留在 [v0.7 运行记录](v0.7-check.txt)。

## 以下为 v0.3.1 及更早的记录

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
`perf/` 入库后测得（历史基线，对应报告已随文档清理移除，不应据此推算当前分支的新性能）。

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
历史 v0.2.0 压力测试报告（已随文档清理移除）。所有有效矩阵用例 `duplicates=0`。

## no-slot 分支验证（2026-12-22）

验证对象：`no-slot` 分支（基点 `cfd2075`），共享内存协议 `PLX_SHM_PROTOCOL_VERSION = 10`（阶段一记录；当前实现为协议 v12，见阶段二、三）。
环境：Docker `ubuntu:24.04`（`plexus-temp-build:0.2.0`），Linux `6.8.0-111-generic`，
8 vCPU，GCC 13.3.0，`--shm-size=2g --security-opt seccomp=unconfined`。
对照组 A 为基点源码 + 同一份等待修复补丁（`tmp/noslot/patches/01-wait-fixes.patch`，
A 与 B 共用完全相同的等待修复）；A0 为未打补丁的基点源码，仅用于证明回归用例能暴露原缺陷。

### 构建

```sh
make debug CC=gcc \
  CFLAGS='-std=c11 -O0 -g3 -Wall -Wextra -Wpedantic -Werror -fPIC -pthread' \
  LDFLAGS='-Wl,--fatal-warnings'
make -C perf CC=gcc \
  CFLAGS='-std=c11 -O2 -g -Wall -Wextra -Wpedantic -Werror -fPIC -pthread'
sh script/run_demo.sh
```

结果：库、daemon、demo 与 perf 工具在 A、B 两棵树上均 `0 warning` 构建通过；
demo 输出 `Plexus demo passed.`；`run_perf.sh` 冒烟 `perf comparison passed`；
`run_topology.sh --subscribe-mode auto --subscribers 20 --topics 1` 在 B 上通过
（`slots=1019`，`duplicates_total=0`），在 A 上按旧上限直接拒绝。

### 等待修复的回归证据

`plx_functest` 用例（`tmp/noslot/tests/`）在三个构建上的结果：

| 用例 | A0（未修复） | A（有槽+修复） | B（no-slot） |
| --- | --- | --- | --- |
| isolation / resubscribe / timeout / slowwrap | pass | pass | pass |
| pollreturn（交付后不得继续阻塞） | **fail**（挂起，`timeout` 退出码 124） | pass | pass |
| waitv（多 topic 阻塞不得忙循环） | **fail**（2 s 等待消耗约 1.1 s CPU） | pass（`cpu_ms=0`） | pass（`cpu_ms=0`） |

`futex_waitv` 的根因：timeout 必须是绝对截止时间，第 5 个系统调用参数为 clockid；
原实现传入相对剩余时长并把 clockid 留成 0（`CLOCK_REALTIME`），内核立即返回
`ETIMEDOUT`，多 topic 阻塞退化为忙循环。

### 功能与生命周期

| 场景 | 结果 |
| --- | --- |
| 订阅隔离（同 ctx 两个订阅独立游标） | 通过 |
| 退订 / 重订不读历史 | 通过 |
| 超时唤醒（300 ms 超时返回 0，发布后立即唤醒） | 通过 |
| 慢读绕环（订阅者不读、发布 500 条后取最新值） | 通过，`last_seq=500`，完整性校验通过 |
| 异常退出后替补（8 个订阅者中 4 个 `kill -9`） | 替补订阅者全部收到最终值 |
| `waiter_count` 残留（阶段一实现） | 强杀 8 个等待者后 `waiters` 由 8 收敛到 1，daemon `waiter_clamps=1`；阶段二改为等待位图后该统计项已移除，残留归零 |
| 旧上限核验 | A：单 topic 第 17 个订阅者返回 `PLX_ERR_BUSY`；B：17/150 全部成功 |

残留说明：收敛只保证上界（存活连接数）。测试中保留了一个发布者连接，
因此残留停在 1 而不是 0；这不是完全恢复，只要仍有连接持有该 topic，残留就被掩盖。

### 单 topic 150 真实订阅进程（B）

复现依赖本次实验工作区的 `tmp/noslot/tests/` 和 `tmp/noslot/baseline-a/`，
两者在仓库外。按工作区说明构建镜像后，从 `plexus/` 的父目录运行：

```sh
mkdir -p tmp/results/replay
docker run --rm --shm-size=2g --security-opt seccomp=unconfined \
  -v "$PWD/plexus:/src:ro" -v "$PWD/tmp/noslot:/noslot:ro" \
  -v "$PWD/tmp/results/replay:/results" plexus-temp-build:0.2.0 bash -ec '
    mkdir -p /work-a
    cp -a /noslot/baseline-a/. /work-a/
    cp -a /src/. /work/
    for tree in /work-a /work; do
      make -C "$tree" clean
      make -C "$tree" debug CC=gcc CFLAGS="-std=c11 -O0 -g3 -Wall -Wextra -Wpedantic -Werror -fPIC -pthread" LDFLAGS="-Wl,--fatal-warnings"
      bash /noslot/tests/harness.sh "$tree" functional
      bash /noslot/tests/harness.sh "$tree" ab 16
    done
    bash /noslot/tests/harness.sh /work fanout 150
    bash /noslot/tests/harness.sh /work ab 150
  '
```

`ready=150 subscribe_failed=0`；`final_received=150 integrity_ok=150`；
最差订阅者最大延迟两轮分别为 5,294 µs 与 4,032 µs；发布者 `publishes≈4000`。
每个进程独立校验载荷 magic、长度、FNV-1a 校验值与确定性填充。
验收时核对 `fanout-work-150/` 中每个订阅者的 `final=1`、`integrity_errors=0`
以及 `final_seq` 与 `pub.log` 的 `last_seq` 一致。本次保留的 150 份日志均为 `4001`。

### A/B 小规模可比实测（1 写 16 订，1 topic，`--topic-size 4194304`，256 B，50 kpps，5 s）

| 构建 | 发布数 | 实际交付总数 | 最差订阅者交付 | 最差订阅者最大延迟 | 订阅侧 CPU 合计 | 完整性错误 |
| --- | --- | --- | --- | --- | --- | --- |
| A | 249,998 | 152,831 | 8,728 | 1,108 µs | 1,823 ms | 0 |
| B | 249,996 | 149,356 | 8,650 | 1,240 µs | 1,820 ms | 0 |

B 在同一参数下扩展到 150 个订阅进程（单 topic）：发布 249,993，实际交付 695,648，
最差订阅者交付 4,421，最差最大延迟 1,726 µs，订阅侧 CPU 合计 5,952 ms，完整性错误 0。

结论与局限：

- 16 订阅者下 B 比 A 少交付约 2.3%，单轮不足以判断是否存在稳定差异。
  订阅侧 CPU 为各进程约 9 秒轮询窗口的累计 CPU 时间，包含 5 秒发布窗口外的等待。
  B 解除了每 topic 的 16 个共享订阅槽限制，异常退出不再占槽；阶段一仍可能残留等待者计数，阶段二已消除。
- 最差订阅者延迟在容器内波动较大（早期轮次出现过 8.6 ms 离群值），单轮数据不足以做延迟结论。
- 交付条数远小于发布数是最新值语义的预期结果；`loss` / `gaps` 只作覆盖统计。
- 未覆盖：多写者预留/提交分离、daemon 崩溃恢复、长时间 soak 与跨节点；本轮不涉及（阶段二、三已补多写者与通知验证）。

## no-slot 阶段二验证（2026-12-22，协议 v11）

阶段二在阶段一之上完成两项正确性改造：等待者改为每 topic 连接位图（替代计数 clamp），
发布区分预留/已提交位置并使用带 owner 的独占 claim。通知策略未改动。

### 设计不变量

1. 读者只读 `committed_pos`，预留但未提交的位置不可见；`committed_pos` 只单调前进。
2. 槽位独占由 claim 保证：`WRITING` 置位期间任何写者都不能进入；槽内位置不早于本次位置时拒绝占槽，
   因此暂停写者恢复后不会覆盖更新一圈的数据。
3. 写者崩溃留下的 `WRITING` claim 由 daemon 在连接断开时回收（`reclaimed_slots`），其他写者不会被锁死；
   槽被占用时写者换位置重试，重试耗尽返回 `PLX_ERR_BUSY`，不阻塞。
4. payload 默认用 `memcpy` 拷贝（定义 `PLX_STRICT_ATOMIC_COPY` 时按 64 位原子字读写），配合 claim 二次校验，避免与并发写者形成数据竞争。
5. 等待位图按连接 ID 置位，daemon 断连时先清位再复用连接 ID；`waiters` 为位图 popcount，
   进程被强杀后即使发布者连接仍存活，`waiters` 也会归零。
6. 同一上下文的并发 `plx_poll` 不受支持；位图按本地上引用计数清位，误用不会提前撤销他人唤醒。

### 回归用例（仓库内，一键入口）

```sh
sh tests/run_regress.sh
```

结果（全部通过，脚本退出码 0）：

```text
PASS writers_reserved_pause: reserved_pause ok: wrap_tag=147 final_tag=1 delivered=2
PASS writers_out_of_order: out_of_order ok: latest_tag=2 delivered=1
PASS writers_kill: kill_writer ok: last_tag=247 delivered=1
PASS writers_lengths: lengths ok: cases=9 delivered=9
PASS waiters: waiters ok: total=8 killed=4 replacements=4 final_waiters=0
PASS reclaim_stat: reclaimed_slots=1
regress: all passed
```

`kill_writer` 与 `waiters` 用例在发布者连接始终存活的前提下运行：前者验证崩溃写者的 claim 被回收后
连续 3 圈发布全部成功，后者验证强杀后 `waiters` 归零、替补订阅者复用连接 ID 仍能收到最终值。

### 复跑的基础验证

| 项目 | 结果 |
| --- | --- |
| 严格 Debug 构建（`-Werror`）+ perf 构建 | 通过 |
| `sh script/run_demo.sh` | `Plexus demo passed.` |
| 单 topic 150 真实订阅进程 | 150 就绪、150 实际收到最终值、完整性 150/150，最差最大延迟 4,269 µs |
| 1W 16S，50 kpps，5 s | 发布 249,999，`pub_errors=0`，交付 153,338，最差订阅者 8,982，最差延迟 1,389 µs，订阅侧 CPU 1,713 ms |
| 4W 16S，每写者 20 kpps，5 s | 发布合计 399,989，`pub_errors=0`，交付 168,370，最差订阅者 10,274，最差延迟 943 µs，订阅侧 CPU 1,490 ms |
| 强杀 8 个等待者（发布者存活） | `waiters` 8 → 0（阶段一为收敛到 1） |

### 剩余风险

- 预留但未提交的位置是永久空洞：`committed_pos` 会越过它，该位置上的消息不会被任何读者读到。
- 暂停写者会长期占用一个槽；若 ring 极小且被占满，发布返回 `PLX_ERR_BUSY`（不阻塞、不死锁）。
- 位置序号为 48 位，约 2.8e14 条消息后耗尽并显式返回错误；按 10 Mpps 计约 0.9 年。
- 未覆盖：多写者长时间 soak、daemon 崩溃恢复、跨节点；通知策略按要求未改动。

## no-slot 阶段二复审修复（2026-12-22）

复审指出的四类竞态先写成必失败回归，再修复；全部通过后复跑基础验证。

### 修复项

1. **等待位图**：`waiter_refs` 是全 ctx 非原子计数，且 enter 只置首个 ring、leave 只清最后一个，
   双 topic 时第二个 topic 的位永远不置。改为每个去重 ring 独立置/清位；
   `plx_poll` 增加上下文原子 guard，重入与并发 poll 返回 `PLX_ERR_BUSY`。
2. **最后已提交样本保护**：占槽条件改为“槽无写者 + 槽内位置早于本次位置 + 槽内位置早于 `committed_pos`”，
   三重条件在同一次 claim CAS 前判定；没有可用槽时有界返回 `PLX_ERR_BUSY`。
3. **崩溃回收与兜底唤醒**：daemon 断连时把该连接仍 `WRITING` 的槽清成空槽（绝不提升半写数据），
   对已完成但未推进的槽补推进 `committed_pos`，并对该连接持有的 topic 做一次不改 `wake_seq` 的
   `FUTEX_WAKE`，避免“已推进未置 dirty 就被杀”造成的永久等待。
4. **控制面失效**：`control_close` 现在清空连接 ID，控制 I/O/协议失败把上下文标记失效，
   全部接口返回 `PLX_ERR_PROTO`，要求重新 `plx_open`；业务错误（如容量不一致）仍保持连接。
5. payload 写入前补 release fence，与读侧 acquire fence + claim 二次校验配对。

### 回归结果（`sh tests/run_regress.sh`，退出码 0）

```text
PASS writers_reserved_pause / out_of_order / kill_writer / lengths
PASS writers_last_sample: published=40 busy=0 last_tag=1100
PASS writers_leak_advance: tag=900
PASS writers_half_written: tag=700
PASS writers_wake_fallback: tag=800
PASS waiters / waiters_dual / waiters_reentry / waiters_concurrent
PASS reclaim_stat: reclaimed_slots=5
regress: all passed
```

修复前同一批用例的失败形态：双 topic 唤醒失败、重入 poll 段错误（递归回调栈溢出）、
并发 poll 未被拒绝、最后样本被覆盖、泄漏槽不可读、推进后被杀无人唤醒。

### 复跑基础验证

| 项目 | 结果 |
| --- | --- |
| 严格 Debug 构建 + perf 构建 | 通过 |
| `sh script/run_demo.sh` | `Plexus demo passed.` |
| 功能用例（isolation/resubscribe/timeout/slowwrap/pollreturn/waitv） | 6/6 通过 |
| 单 topic 150 真实订阅进程 | 150 就绪、150 实际收到最终值、完整性 150/150，最差最大延迟 5,657 µs |
| 4W 16S，每写者 20 kpps，5 s | 发布 399,994，`pub_errors=0`，交付 159,343，最差订阅者 9,399，最差延迟 824 µs |

### 剩余风险

- 页对齐下最小容量为 3 槽；两个槽被暂停写者占住时只剩最后样本槽可用，发布返回 `PLX_ERR_BUSY`。
- 预留未提交的位置是永久空洞；位置序号 48 位，耗尽后显式报错。
- 断连兜底唤醒只覆盖该连接持有的 topic；跨连接协作场景未覆盖。
- 未覆盖多写者长 soak、daemon 崩溃恢复、跨节点；通知策略未改动。

## no-slot 阶段三：通知与合并验收（2026-12-22，协议 v12）

### 漏唤醒修复

`plxd_wake_topics` 原来只做 `FUTEX_WAKE` 不改等待字：读者已二次扫描但尚未进入 futex 时，
唤醒会被丢弃，`poll(-1)` 可能永久睡眠。修复：

- ring 头新增独立等待字 `doorbell`（偏移 180），`wake_seq` 只保留 publishes 统计语义；
- 发布在推进后递增 `wake_seq` 与 `doorbell` 并置 dirty，WAIT/WAITV/WAKE 全部改用 `doorbell`；
- 断连兜底先递增 `doorbell` 再唤醒，且位图为空时跳过系统调用（等待字已变，读者入睡前会复查）。

确定性回归 `regress_notify missed_wake`：读者用 pre-wait 钩子停在“已扫描、未入睡”，
写者死在“已推进、未置 dirty”，等 daemon 处理完断连后放行读者——无后续发布也必须收到，
且 `publishes=0`（兜底不虚增统计）。

同时合入的 daemon 侧优化：干净 topic 只读 `dirty` 不做 RMW；断连清位先读后写，位已清则跳过。

### 通知候选实验（未合入）

`tmp/noslot/candidate-directwake` 用 `PLX_DIRECT_WAKE` 让发布者直接 `FUTEX_WAKE`，
与 daemon 基线同编译同负载对比（1W、50 kpps、5 s、4 MiB topic）：

| 扇出 | 构建 | 发布数 | 交付总数 | 最差延迟 | 平均延迟 | 发布 CPU | 订阅 CPU | daemon CPU |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 2（三轮均值） | 基线 | ~249,976 | ~21,300 | 685–1,202 µs | ~32 µs | ~475 ms | ~304 ms | ~740 ms |
| 2（三轮均值） | 候选 | ~249,986 | ~75,100 | 379–1,076 µs | ~4 µs | ~797 ms | ~441 ms | ~580 ms |
| 16 | 基线 | 249,976 | 147,313 | 2,795 µs | 71 µs | 673 ms | 1,838 ms | 1,370 ms |
| 16 | 候选 | 249,974 | 912,566 | 2,843 µs | 13 µs | 2,708 ms | 6,514 ms | 630 ms |
| 150 | 基线 | 249,965 | 706,906 | 14,687 µs | 118 µs | 550 ms | 6,045 ms | 2,450 ms |
| 150 | 候选 | 14,560 | 2,089,561 | 2,473 µs | 210 µs | 4,326 ms | 15,465 ms | 1,190 ms |

结论：**不合入**。候选在小扇出下交付量与尾延迟明显更好，但发布热路径出现 syscall，
发布 CPU 上升约 70%；150 扇出时发布吞吐从 25 万跌到 1.5 万（发布者把时间花在唤醒 150 个等待者），
订阅侧 CPU 翻倍。默认路径必须无 syscall，因此保留 daemon 合并唤醒作为基线。

### 回归脚本加固与新增用例

`tests/run_regress.sh` 本轮修正：

- 扇出阶段不再忽略 `wait` 非零退出，任一订阅进程失败即整体失败；
- 逐个核对订阅者 `final_seq` 与发布者一致、非空、`final=1`、`integrity_errors=0`；
- 校验 `FANOUT_N`（正整数、1..512），并在扇出前后确认 `plexusd` 仍存活。

新增入库用例（原先只在 `tmp/`）：`notify timeout`（300 ms 超时确实等待、发布后唤醒、等待位归零）、
`notify poll_return`（交付后 `plx_poll(-1)` 立即返回）、`notify slow_resubscribe`
（慢读绕环取最新完整值、退订重订不读历史）。

页大小假设：槽数由 `(round_up_page(topic_size) - sizeof(ring)) / sizeof(slot)` 推导，
`slow_resubscribe` 的 65536 区域与扇出的 4194304 区域都按 **4 KiB 页** 计算（约 15 与 1019 槽）。

### 合并前验收（实际命令与结果）

```sh
# 严格构建、perf 构建与 demo
make debug CC=gcc CFLAGS='-std=c11 -O0 -g3 -Wall -Wextra -Wpedantic -Werror -fPIC -pthread' \
  LDFLAGS='-Wl,--fatal-warnings'
make -C perf CC=gcc CFLAGS='-std=c11 -O2 -g -Wall -Wextra -Wpedantic -Werror -fPIC -pthread'
sh script/run_demo.sh

# 默认全量回归（含 150 独立进程真实扇出）
sh tests/run_regress.sh

# ASan + UBSan 实跑：构建与运行使用同一组环境变量，脚本内 clean 不会重编成默认配置
CFLAGS='-std=c11 -O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer' \
LDFLAGS='-fsanitize=address,undefined' \
UBSAN_OPTIONS=halt_on_error=1 ASAN_OPTIONS=detect_leaks=1 \
FANOUT_N=8 sh tests/run_regress.sh
ldd tests/build/bin/regress_notify | grep -E 'asan|ubsan'

# 60 s 小环（容量 3）多写者压力：全部写者退出后发布唯一 FINAL
bash tmp/noslot/tests/stress_small.sh /work 60000 4 4
```

| 项目 | 结果 |
| --- | --- |
| 严格构建 + perf 构建 + demo | 通过，`Plexus demo passed.` |
| `sh tests/run_regress.sh`（默认 150） | 退出码 0；19 个用例全通过；`fanout: n=150 final_seq=4000 all_match=1 worst_max_lat_us=3935` |
| ASan + UBSan（`FANOUT_N=8`） | 退出码 0；`ldd` 确认 `libasan.so.8` 与 `libubsan.so.1`；日志中 AddressSanitizer / UBSan / LeakSanitizer 报告数为 0；构建日志保留在 `tests/build.log` |
| 60 s 小环 4W4R 压力 | 写者 4 个共发布 413,915,223（`busy=55,536`）；读者 4 个共交付 618,124,383，`integrity_errors=0`；唯一 FINAL `seq=6840143426475589633`，4/4 读者 `final_seq` 完全一致 |

说明：早前一次“sanitize 后跑回归”实际被脚本内 `make clean` 重编成默认配置，不构成 ASan 实跑，
本轮已改为在同一条命令上设置 `CFLAGS`/`LDFLAGS`/`UBSAN_OPTIONS` 并用 `ldd` 与日志复核。
早前一次压力测试里每个写者各自发 FINAL，读者 `final_seq` 不一致，无法证明最后值一致；
现已改为写者全部退出后由协调进程发布唯一 FINAL 并逐读者核对。

### 局限

- 未提交/推送；GitHub Action 需要 commit message 第二行起出现独立行 `action: debug` 才构建并跑 demo，
  本轮不涉及提交，因此未触发。
- 150 扇出基线的最差延迟在容器内波动大（1.7 ms ~ 14.7 ms），单轮数据不足以做延迟结论。
- 候选实验只覆盖单写者；多写者直接唤醒未评估。
- ASan/UBSan 只跑了 `FANOUT_N=8` 与全部功能/并发用例，未跑 150 扇出与 60 s 压力。
- 未覆盖多写者长 soak（>60 s）、daemon 崩溃恢复、跨节点。

## v0.3.1：固定 4 槽 SeqLock + direct 直唤验证（2026-12-28，协议 v13）

### 验证环境

- 容器镜像：`plexus-temp-build:0.3.0`（Ubuntu 24.04，x86_64，Linux 6.8.0-111-generic，8 核，`--shm-size=2g`）；
- 编译选项：严格 `-std=c11 -Wall -Wextra -Wpedantic -Werror -fPIC -pthread` 与 `-Wl,--fatal-warnings`；
- 校验产物：`libplexus.so.0.3.1`、`libplexus.so.0`、`libplexus.so`、`plexusd`、`procTX`、`procRX`、`perfTX`、`perfRX`；另验证 `-DPLX_STRICT_ATOMIC_COPY` 严格原子字路径构建通过。

### 功能与回归验证

1. `sh script/run_demo.sh`：通过（`Plexus demo passed.`）。
2. `sh tests/run_regress.sh`（默认 `direct` 模式）：20/20 全通过（含 `writers_last_sample` 3 个暂停写者占满非 active 槽后返回 `PLX_ERR_BUSY`、`fanout n=150 final_seq=3998 all_match=1 worst_max_lat_us=3377`、`reclaim_stat: reclaimed_slots=7`）。
3. `PLXD_NOTIFY_MODE=adaptive sh tests/run_regress.sh`（daemon 合并回退模式）：20/20 全通过（`fanout n=150 final_seq=4001 all_match=1 worst_max_lat_us=2895`、`reclaim_stat: reclaimed_slots=7`）。

### 关键性能对比（vs v0.3.0 / 协议 v12 baseline）

所有压测用例均满足 `duplicates_total=0`、`pub_errors_total=0`、`completeness=pass`、`consistency=pass`：

| 场景 | v0.3.0 (v12) | v0.3.1 (v13, 默认 direct) | v0.3.1 (adaptive 回退) |
| --- | --- | --- | --- |
| Ping-pong 同核 RTT p50 / p99 | 1216.4 / 2235.5 µs | **6.9 / 37.2 µs** | 1203.1 / 2236.5 µs |
| Ping-pong 跨核 RTT p50 / p99 | 1207.9 / 2228.4 µs | **59.4 / 114.4 µs** | 1218.2 / 2244.8 µs |
| 1W1T1S 1k p99 | 976 µs | **149 µs** | - |
| 1W1T1S 10k p99 | 579 µs | **111 µs** | - |
| 1W1T1S 100k p99 | 94 µs | **78 µs** | - |
| 1W1T1S unlimited 256B TX | 13.29M pps | **15.83M pps** | - |
| 1W1T1S unlimited 4KB TX | 2.39M pps | **10.69M pps** | - |
| 1W1T1S rxcap 256B RX med | 4.31M pps | **6.29M pps** | - |
| 1W1T1S rxcap 4KB RX med | 0.52M pps | **2.65M pps** | - |
| 1W1T16S 1M p99 max / RX med | 796 µs / 213.7k | **46 µs / 422.5k** | - |
| 4W1T4S 1M block RX med | 2.04M pps | **2.64M pps** (again=1.08M) | - |
| 1W1T32S 100k / 1M | - | 99.98k / 269.1k pps | - |
| 1W1T64S 10k / 100k | - | 8.71k / 9.01k pps | 99.98k pps (p99 max 623 µs) |
| 1W1T150S 1k | - | 988.4 pps (p99 med 669.5 µs) | - |
| 1W16T150S 60k | 959.8k pps (p99 max 2293 µs) | 111.5k pps (p99 max 162 µs) | **959.9k pps** (p99 max 2561 µs) |
| 4W16T150S 25k | 1.60M pps (p99 max 1194 µs) | 848.1k pps (p99 max 152 µs) | **1.60M pps** (p99 max 864 µs) |

说明：高订阅数（64S 及以上）且要求极致发布吞吐时，`direct` 模式受发布线程内 `FUTEX_WAKE(INT_MAX)` 核开销制约（如 64S 单核约 ~9kHz、1W16T150S 60k 约 111k pps）；切换 `PLXD_NOTIFY_MODE=adaptive` 即可恢复 daemon 合并吞吐（64S 100k 满速、1W16T150S 60k 960k pps、4W16T150S 25k 1.60M pps）。

## v0.3.1：正确性修复复验（基线 `ccc1859`）

环境：隔离的 x86-64 Ubuntu 24.04 容器，Linux 6.8，GCC，独立 IPC；以只读方式挂载仓库，在容器副本中构建、运行。

| 检查 | 结果 |
| --- | --- |
| 严格 Debug 构建（`-Werror`、链接器 fatal warnings）与双 topic demo | 通过 |
| 严格 perf 构建与拓扑收发冒烟（1W1T1S，两轮） | 通过；完整性、一致性均通过 |
| 回归：默认 `direct` | 25/25，150 个独立订阅进程的最终值全部匹配 |
| 回归：`PLXD_NOTIFY_MODE=adaptive` | 25/25，150 个独立订阅进程的最终值全部匹配 |
| ASan / UBSan 回归（`FANOUT_N=8`，确认两种运行库均已链接） | 25/25，无 sanitizer 报告 |
| 反向验证：独立副本恢复旧行为 | 跨客户端大小冲突、重复启动、合并唤醒、直唤登记、订阅跳过未提交样本、复用槽提前交付六项均按预期失败 |

未重跑完整性能矩阵；上节的吞吐和延迟属于修复前的历史基线，不代表恢复原子拷贝和变更唤醒握手后的性能。

## v0.3.1：仅直唤（协议 v14）复验

环境：x86-64 Ubuntu 24.04 容器、Linux 6.8、GCC 13；独立 IPC，以只读方式挂载仓库，在容器内副本构建和运行。

| 检查 | 结果 |
| --- | --- |
| 严格 Debug / Release / Perf 构建（`-Werror` 和链接器 fatal warnings）、双 topic demo | 通过 |
| 仅直唤回归，含双 topic 等待、断连回收、重复启动拒绝 | 24/24；150 个独立订阅进程最终值一致 |
| ASan / UBSan（`FANOUT_N=8`，确认运行库链接） | 24/24，无 sanitizer 报告 |
| perf 冒烟：双 topic 一轮；1 写者、3 topic、4 订阅进程两轮 | 通过，无发布错误；拓扑完整性、一致性均通过 |
| v14 布局与旧配置隔离 | ring 448 B、单槽 4160 B、最小区域 17088 B、公开统计结构 32 B。在旧通知环境变量存在时 demo 仍通过，仅使用 v14 资源名。 |

此轮未重跑完整性能矩阵或 100 topic 同时突发实验；旧版 A/B 数据只用于记录取舍，不代表 v14 的吞吐或时延。

## v0.3.1：断连与订阅精简复验（协议 v14）

环境同上：x86-64 Ubuntu 24.04 容器、Linux 6.8、GCC 13，仓库以只读方式挂载，构建和运行在容器副本。公开 API 和共享内存协议不变。

| 检查 | 结果 |
| --- | --- |
| 严格 Debug / Release / Perf 构建、双 topic demo | 通过 |
| 全量回归，含 150 个独立订阅进程 | 26/26；最终值全部匹配 |
| ASan / UBSan / 泄漏检查（`FANOUT_N=8`） | 26/26，无报告，确认两种运行库均已链接 |
| 拓扑 perf 冒烟：1 写者、3 topic、4 订阅进程 | 两轮通过 |

新增用例覆盖同一连接异常退出后两个 topic 的等待位清零、最后一个引用释放后可用不同大小重新申请，以及同 topic 多订阅的独立游标、精确退订与关闭清理。写者已发布但未敲门铃的断连兜底仍由现有回归覆盖。未重跑完整性能矩阵。

## v0.3.1：内部逻辑精简复验（协议 v14）

环境同上。上下文内嵌后端状态，等待尝试统一清理，daemon 一处维护会话的 topic 登记与引用；公开接口和共享协议不变。

| 检查 | 结果 |
| --- | --- |
| 严格 Debug / Release / Perf 构建、双 topic demo | 通过 |
| 全量回归，含 150 个独立订阅进程 | 27/27；最终值全部匹配 |
| ASan / UBSan / 泄漏检查（`FANOUT_N=8`） | 27/27，无报告，确认两种运行库均已链接 |
| 拓扑 perf 冒烟：1 写者、3 topic、4 订阅进程 | 两轮通过 |
| 容器内独立 futex 故障注入 | `EINTR` 重试、硬错误返回且清位、`ENOSYS` 后回退并记住能力、有限超时后清位均通过 |

新增控制协议回归绕过客户端缓存，覆盖会话达到 1024 个 topic 上限后重复登记仍成功、新登记被拒绝、断连后无残留引用。单 topic 超时用例在超时返回后立即确认等待位清零。本轮未重跑完整性能矩阵。
