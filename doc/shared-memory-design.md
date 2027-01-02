# Plexus v0.33.0 共享内存设计 · v29

## 对象和生命周期

`src/lib/shm_protocol.h` 定义本机 v29 布局与控制报文。`plexusd` 是唯一分配者。默认 POSIX shm 为 `/plx-<uid>-arena-v29`，Unix 控制 socket 和单例锁为 `/tmp/plx-<uid>-daemon-v29.{sock,lock}`。可选 `PLX_INSTANCE` 给这三个名称追加相同的 `-实例名`。

业务写入首次查找映射未命中时，`PLXD_OP_ENSURE_TOPIC` 用原请求的 `max_size` 字段传递本条的实际长度。控制线程按完整名称查找，命中时校验载荷是否适配，未命中才选档并规划路由。响应复用 WATCH 专用字段返回原始规格，客户端据此校验描述符数量、区域和槽步长。自动创建时在元数据中保存长度加一，零值留给显式变长模式。订阅和网络工作线程预映射不决定源的长度。发布引用一直保留到上下文关闭。

`plx_topic_init` 通过上下文持有的 `SOCK_SEQPACKET` 连接登记。daemon 校验 UID、名称、原始大小和配额，用 `SCM_RIGHTS` 返回 data、meta 和可选 large 的描述符。客户端独立映射固定区域，以目录索引和 generation 绑定数据与通知表。arena 按页增长，客户端已有映射不随 daemon 重映射而失效。每个连接对同一 topic 只计一次引用，引用表按需增长，最多 4096 条连接。开启网络且配置 topic 时，网络线程占用一条连接并持有全部配置 topic。

| 对象 | 结构与用途 |
| --- | --- |
| data arena | 首个页为头，其余为固定区域。普通区含 128 B 的 ring 头及 4 个 4160 B 的槽。小载荷见[分档布局](scale.md)。兼容旧调用方，下限 17088 B，加上独立 SET 槽后，4 KiB 页上最小占 24576 B。默认上限 1 GiB |
| meta memfd | 65536 个 64 B 的目录项按需分配物理页，另有 4096 个同尺寸的连接通知项及对应的脏位图，在控制连接建立时按需分配物理页。索引覆盖整个 arena 能容纳的 topic。每项含名称偏移、代际、门铃、统计、指向等待、订阅和 SET 位图的分段掩码 |
| 大对象 memfd | `max_size` 达到 1 MiB 时独立分配，四段各 `max_size` 字节，每个写者在每个槽记录已成功预留的长度。仅当长度增长时用 `posix_fallocate` 分配增量。小于等于 4096 B 仍写入槽内。超过 4096 B 时数据直接复制一次到所选段内 |

客户端用开放寻址表保存映射指针，按完整名称处理冲突。表中有效项与删除标记合计达到 75% 后，下次插入会重建或扩容。重建仅移动指针，清空最后一条映射时释放整张表。daemon 按订阅存储追加式匹配项数组，首项指针内联，按页枚举直接从请求下标开始。每个具体 topic 仍保留独立的投递成员链。

断连时，daemon 扫描该连接登记的 topic，清理等待位、订阅位、大对象 pin 和 owner，递增门铃并按需兜底唤醒。最后一个引用离开后，标记失效、关闭大对象描述符并合并空闲区域。正常退出时先停止网络线程再回收本机连接。重启会清理遗留名称并新建 arena。本机旧客户端必须重新建立上下文，匿名 memfd 的最后一个引用关闭后由内核回收。

每个本机微型状态的数据区包含 96 B 的头和四个 24 B 的槽。版本分配计数位于首条缓存行。控制字、四个 16 位 owner、四个 8 位长度和独立 SET 从第二条缓存行开始。普通槽从偏移 64 B 起存外部载荷。元数据文件为每个索引保留按需分配的扩展区，镜像存源版本、启动代际和年龄，连接门铃存变化位图。

### 分段连接表

控制线程从 32 个连接槽按需倍增至 4096 个。每个连接单独分配最多 64 个逻辑订阅位置，按需路由的节点登记总数受 16 位线格式限制。每个 topic 仅为实际引用过的 64 连接区段准备 24 B，三个 64 位字分别表示等待、订阅和在途命令。先初始化再原子公开，区段在同一代际内保留，重用前清空。每个 SET 只为有目标的区段分配独立确认数组，保留每个订阅 ID。大对象读者位图使用单独的稀疏区域。

元数据 memfd 的虚拟地址范围大于实际驻留量，在 64 位 Linux 上按需映射使用。连接数还受进程文件描述符上限影响。

### 共享名称池

元数据文件末尾按含结尾零字节的长度划分 8、16、32、65 B 四个区。每个区按需实际分配，最多可容纳全目录。daemon 私有位图管理空位。每个具体名称只在本机目录中保存一份，跨进程使用偏移。目录索引与代际共同标识实例，销毁前不移动名称。客户端缓存哈希用于退订后移除索引，回调只借用仍被引用的名称。独立的网络登记与配置仍保留各自的名称。

## 通配订阅

v19 起在通知表末尾给每条控制连接保留一个目录门铃，另有独立的变化位图。`PLXD_OP_WATCH` 登记精确名称或星号模式，可以从空目录开始，无需为模式分配 ring。daemon 按订阅 ID 保存具体成员列表，同时按 topic 索引反向查找 SET 确认对象。字符串匹配只在登记和创建新 topic 时进行。每个订阅 ID 在一个具体 topic 上最多绑定一次。

新 topic 的第一份可写映射返回之前，daemon 先固定全部匹配关系和读取起点，再更新目录版本并唤醒等待者。客户端经 `PLXD_SUB_LIST` 分页读取新增成员，直接使用已登记的版本建立各自的游标。即使第一次 `plx_poll` 晚于写入，也能读到新值。连接断开或按 ID 退订时，daemon 移除整个模式下的兴趣位和待确认项，同时保留其他匹配同一 topic 的订阅。

## v29 小区域与共享映射

1 至 8 B 的载荷使用四个槽头末尾的独立 64 位原子字。SET 长度和数据放在 ring 头内预留空间，四个 PUB 槽仍能独立提交和校验。小区域在每页内按 192、1024、2048 B 的规格排列，单项不跨页。最后一项吸收不足一个区域的页尾，释放时将其归还。普通区域按页对齐。从空闲块分配时保留前后空隙，回收时按地址合并，文件尾只按整页扩展。

每个上下文按文件页号缓存页内区域的映射。最后一个本地引用移除后才解除整页映射。各 topic 独立校验名称、区域大小和代际，同页邻居退出时保留其余引用。

## 自动映射与主动初始化

`PLXD_OP_MAP` 只映射已经绑定的具体名称。最后一个绑定退出后，双方释放自动映射和连接配额。应用调用 `plx_topic_init` 会把同名自动映射转成显式引用，保留至上下文关闭。已导出的路由编号仍按 daemon 生命周期保留。映射失败发生在成功登记之后时，客户端使该连接失效，由 daemon 统一撤销引用。

## v20 跨节点订阅起点

每个具体绑定单独保存首次 FILTER_ACK 对应的源 boot 和已提交版本。不同订阅的登记回执共用一项通知元数据。读者第一次轮询时，如果共享回执已被更新的登记覆盖，就通过 PLXD_SUB_ORIGIN 读回自己绑定的起点。未被覆盖的读者直接使用通知表。此查询仅在绑定初始化时需要。升级后一起重启本机 daemon 和应用，数据槽布局保持不变。

## 确认消息

通知表每项 64 B。topic 行保留 `set_state`、`set_members`、代际和唤醒计数。连接通知行在对应位置保存目录变更版本和分组索引开关。发布计数与忙计数移至数据区头部，控制字仍从偏移 64 B 开始。网络 topic 在独立回执区按顺序锁读写登记代次、源 boot 与已提交 PUB 版本。每个镜像槽的源 boot 存在独立扩展区，重启后源版本可以从头计数。

普通 4096 B 载荷规格的独立 SET 槽从偏移 16768 B 开始，含原子长度 4 B 和 payload 4096 B。每个数据区至少容纳 20868 B，API 仍接受原来的 17088 B 申请值。发布者用 CAS 将空闲状态换成连接号加一，随后写入 SET 槽并原子提交长度。没有订阅者时直接标记完成。有订阅者时用非阻塞控制记录通知 daemon。daemon 取走请求后将状态改为已接管。确认结束时写回最终结果并唤醒等待写入的进程。等待超时只影响等待者。若发布者在占用后、提交前异常退出，连接清理会回收该占用。已提交的消息继续投递。

`set_members` 原子记录本机订阅数、远端节点数和成员版本。daemon 记录每个订阅槽和远端节点加入时的版本，处理单向提交时排除晚到的订阅。回调返回后按投递 ID 和订阅槽确认。退订或断连时先清除旧槽的待确认记录再允许复用。`plx_pub` 继续直写共享内存。详见[写前等待](set.md)。

## 发布与快照

1. CAS 获得一个非 active 槽的独立原子 owner，并复查 active。大对象模式还要确认没有读者固定该槽。全部候选忙或竞争重试超限时返回 `PLX_ERR_BUSY`。
2. 槽 `seq` 先改为奇数。分配唯一的 `pub_seq`，写入数据、长度、源版本和本地时间，最后以 release 存储写入 `seq = version << 1`。读者只接受偶数，使用 `seq >> 1` 恢复版本。已分配序号可以出现间隙。版本到达上限后不复用。
3. `ctrl` 的高 62 位放已提交版本、低 2 位放槽号。只有更新的版本能 CAS 替换整字。随后单独释放 owner。版本到达上限后拒绝继续分配，避免旧布局的 26 位计数回绕。崩溃回收只可能补交偶数 `seq` 且版本更高的槽。
4. 先完成 data 提交，再增加 meta 门铃，按需直接唤醒等待者。本机订阅者的游标仍在进程内。仅首次订阅和最后退订更新该连接的兴趣位。轮询休眠另用独立的等待位图。
5. `plx_poll` 和 `plx_snapshot` 复用一次稳定读取，复制前后检查槽序号和完整 `ctrl`。大对象回调前先设置本连接的读者位，再以顺序一致的原子操作复查 `ctrl`，回调后清位。写者选槽时复查 `ctrl` 后再查读者位，避免覆盖仍在使用的段。`plx_snapshot` 仅返回小样本。

本机 API 见 [使用说明](api-usage.md)，网络线程持有的镜像与延迟口径见 [双机指南](two-node.md)。

---

<details>
<summary>历史归档 · v0.3.1 / v14（旧版行为和命令）</summary>

# Plexus daemon 全局共享内存方案（v0.3.1，协议 v14）

## 1. 目标与边界

自 v0.2.0 起，`plexusd` 承担唯一的全局共享内存管理（当前 v0.3.1，协议 v14）：

- daemon 创建全局 POSIX shm arena，并按页扩展；
- 每个 topic 的写入区域由 daemon 分配，记录固定 `offset / region_size / capacity`；
- 新增 `plx_topic_init(plx, topic, max_size)`，首次申请携带整个 topic 区域的总字节上限；
- topic 区域分配后不动态扩容，不在发布路径申请新内存；
- lib 只在 daemon 返回的偏移区域写 ring，业务 payload 不经过 daemon；
- 本分支只保留这一条共享内存数据面，没有编译期后端选择，`plx_topic_init` 是每个
  topic 使用前的必经步骤。

本版本不做 daemon 崩溃后的 topic 恢复、跨节点传输、DPDK 或 eBPF 数据面。

## 2. 进程与数据路径

```text
procTX / procRX
       |
       | plx_topic_init：固定 SEQPACKET 控制请求
       v
    plexusd
       | 创建/扩展全局 arena，返回 offset + region_size + capacity
       |
       v
全局 POSIX shm：/plx-<uid>-arena-v14
       |
       +-- 第 0 页：arena header
       +-- topic A：固定页范围，ring header + slots
       +-- topic B：固定页范围，ring header + slots

初始化完成后：
TX --原子预留/写槽/release 提交--> topic ring --acquire 读取--> RX
TX --等待位图非空：FUTEX_WAKE(doorbell)------------------------> RX
RX 空调用路径 --FUTEX_WAIT--> 睡眠
```

daemon 不读取、写入或转发业务帧。控制 socket 只携带 topic 名称和 `max_size`，响应只携带分配元数据。正常通知由发布者直唤，daemon 不扫描 topic 做通知。

## 3. 公共 API

```c
int plx_topic_init(plx_ctx_t *plx, const char *topic, size_t max_size);
```

`max_size` 是该 topic **整个 ring 区域的总字节数**，包含 ring header 和消息槽，不是单条 payload 大小。

规则：

1. shared memory 后端发布或订阅前，必须对相同 topic 成功执行 `plx_topic_init`；
2. 同一进程上下文重复初始化同一 topic 时，`max_size` 必须一致；
3. 不同进程重复初始化由 daemon 做幂等处理，原始 `max_size` 不一致返回 `PLX_ERR_INVAL`；
4. daemon 按页向上取整，额外对齐空间也属于该 topic 的固定区域；
5. 未初始化就发布或订阅返回 `PLX_ERR_NOTFOUND`；
6. 区域只分配一次；空间不足通过覆盖旧值和“订阅者只取最新值”语义体现，不动态扩展。

demo 中 TX 和 RX 都使用 `64 * 1024` 字节初始化 `demo.basic` 和 `demo.second`。

## 4. 全局 arena 与 topic 布局

共享定义位于 `src/lib/shm_protocol.h`，daemon 与 lib 使用同一份布局。

### 4.1 arena header

第 0 页保留给 `plxd_arena_header_t`：

- `magic / version / header_size / page_size`：识别布局；
- `mapped_size`：当前按页扩展后的文件大小；
- `max_size`：默认上限 1 GiB；
- `topic_count`：已经分配的固定 topic 数。

第一个 topic 从第 1 页开始，后续区域连续、页对齐、不重叠。

### 4.2 topic ring

每个 topic 区域包含：

- `plx_shm_ring_t`：完整 topic、FNV-1a 64 哈希、固定区域大小、消息容量、`ctrl`、`pub_seq`、门铃、通知统计与 256 bit 等待位图；
- `plx_shm_slot_t[4]`：固定 4 槽 SeqLock 池（`seq`、`version`、`payload_len`、64 B 对齐的 4096 B payload；默认 `memcpy`，定义 `PLX_STRICT_ATOMIC_COPY` 时使用 64 位原子字拷贝）；
- 协议 v10 起共享内存不再保存订阅槽和读游标：读游标由每个订阅在进程本地维护，
  topic 已在 ring 中唯一确定，不再为每条消息重复写入。

v14 固定 `capacity = PLX_SHM_SLOT_COUNT = 4`；最小区域为 `sizeof(plx_shm_ring_t) + 4 * sizeof(plx_shm_slot_t)`，即 17088 字节（4 KiB 页对齐后为 20480 字节）。增大区域不会增加槽数。最大 topic 字符串 64 字节，单条 payload 仍为 4096 字节。

## 5. 分配协议

控制面使用当前用户的 `AF_UNIX SOCK_SEQPACKET`：

- socket：`/tmp/plx-<uid>-daemon-v14.sock`；
- 单例锁：`/tmp/plx-<uid>-daemon-v14.lock`；
- arena：`/plx-<uid>-arena-v14`。

控制连接是进程级长连接。v14 不与旧协议混用，切换时需一起重建并重启 daemon 与客户端。

请求包含 magic、版本、结构大小、操作码、完整 topic 和 `max_size`。响应包含状态、偏移、页对齐区域大小、容量和连接 ID。
同一进程的一条控制连接可连续发送多个注册请求，topic 数与连接数无关。

daemon 顺序执行：

1. 校验协议、topic 终止与尾部零填充、最小布局和全局上限；
2. 若 topic 已存在，检查 `max_size` 一致；同一会话只记录一次引用；
3. 否则从 `arena_used` 分配页对齐区域；
4. `ftruncate` 扩展全局文件并更新 daemon 自己的 mmap；
5. 只初始化新 topic 的 ring 元数据，release 发布 `PLX_SHM_RING_READY`；
6. 保存 topic 记录、增加引用，并把记录编号加入该会话；
7. 连接关闭或客户端退出时，释放该会话的全部 topic 引用；
8. 引用归零时逻辑销毁 topic：移除哈希索引和记录，`arena header` 的 `topic_count` 递减；
   区域加入空闲链表，后续分配优先复用。

lib 在首次 topic_init 时建立控制连接并在上下文生命周期内复用；收到响应后打开全局 arena，
按返回偏移 mmap 一次并加入上下文 topic 缓存。后续发布按名称哈希查找，不再 `shm_open` 或 `mmap`。

## 6. 并发与事件

### 6.1 注册与发布

发布路径与订阅注册/退订都不加锁：共享内存中没有需要互斥分配的订阅槽位，新订阅者读取 active 槽版本并复核槽序号和 `ctrl`，不需要发布者参与；无法在有限重试内取得稳定版本时返回 `PLX_ERR_BUSY`。

每个订阅只分配一个进程本地节点，直接持有 topic 指针和读游标：

```text
subscription = { ID, 回调及参数, topic 区域指针, cursor（本地读游标）, next }
```

新订阅者从当时已成为 active 的样本版本开始，不接收历史消息，也不跳过尚未发布的样本；退订只释放指定本地节点，不释放或重用 topic 区域。
订阅数因此不再受固定槽位限制，也不会因为进程异常退出遗留共享状态。

### 6.2 发布（协议 v14，固定 4 槽 SeqLock）

1. 查找已初始化 topic 缓存（含单槽 `last_topic` 快速缓存）；
2. 读取单一原子控制字 `ctrl`（`active_idx` 2 bit + `slot_owner[0..3]` 各 9 bit + `ctrl_gen` 26 bit），CAS 抢占一个非 active 且 `owner == 0` 的空闲槽并写入 `owner = connection_id + 1`（最多重试 `PLX_SHM_CLAIM_RETRIES=64` 次，仍失败返回 `PLX_ERR_BUSY`）；
3. 设置新的奇数 `seq` 开始写入；崩溃遗留的奇数槽不经过偶数；
4. 从 `pub_seq` 分配版本，写入 `version`、`payload_len` 与 `payload`（默认 `memcpy` 拷贝，定义 `PLX_STRICT_ATOMIC_COPY` 时使用 64 位原子字拷贝），再以 release 存储将 `seq` 递增为偶数；
5. CAS 清除本槽 `owner`，仅在 `my_version > active_ver` 且仍由本连接持有时切换 `active_idx`；
6. 更新 `publish_count`，以 `seq_cst` 递增 `doorbell`，之后检查等待位图，非空才直接调用 `FUTEX_WAKE(INT_MAX)`；
7. 没有订阅者也写入 ring；订阅者只取最新可读值。

不变式：

- active 槽不被并发抢占，写者只写自己持有的非 active 槽；
- 仅在 `my_version > active_ver` 时切换 `active_idx`，乱序完成不会让最新样本倒退；
- 除 active 槽外 3 个槽均被占用时有界返回 `PLX_ERR_BUSY`；
- 写者崩溃时 daemon 在断连时扫描 `ctrl` 的 `slot_owner`：奇数 `seq` 半写槽绝不提升为 active，偶数 `seq` 且 `version > active_ver` 的槽补推进为 `active_idx`，并先 `seq_cst` 递增 `doorbell` 再做兜底 `FUTEX_WAKE`（不计入发布数或发布者直唤次数）；
- 慢读者不产生背压，只会让最新值覆盖更快。

### 6.3 接收

`plx_poll` 从 `ctrl.active_idx` 选择槽，读取偶数 `seq`，若 `version > cursor` 则复制有效 payload（默认 `memcpy`，定义 `PLX_STRICT_ATOMIC_COPY` 时按 64 位原子字）。acquire fence 后复核槽序号和完整 `ctrl`，两者不变才可确认快照，同时避免把已复用但尚未发布的槽误当成 active。单订阅最多尝试 8 次；阻塞 poll 在二次扫描遇到快照竞争时先重扫，不按空 topic 入睡。交付时推进游标并同步执行回调；topic 与本地 payload 副本仅在回调期间有效。每轮最多处理 `PLX_POLL_BATCH` 条，轮转起点用于避免后排订阅饥饿。

空 ring 时订阅者先在 topic 的等待位图上置本连接的 bit（每个去重 ring 独立以 `seq_cst` 置位），读取 `doorbell`（`seq_cst`）作为 expected，再次检查所有订阅，然后等待门铃：单 topic 用 `FUTEX_WAIT`（相对超时），多 topic 用 `futex_waitv`（绝对截止时间，clockid 必须传 `CLOCK_MONOTONIC`），等待字统一为 `doorbell`；退出路径仅清除本连接登记的等待位。同一上下文的重入与并发 `plx_poll` 由原子 guard 拒绝并返回 `PLX_ERR_BUSY`。EAGAIN 表示等待期间门铃已变化，EINTR 使用原单调时钟截止点重试。控制面 I/O 失败会让上下文失效并清空连接 ID，必须重新 `plx_open`。

直唤路径先更新门铃再检查等待位图。若读者已完成等待登记且仍持旧门铃值，发布者会尝试唤醒；若读者尚未进内核，门铃值变化让 futex 等待立即重查。断连时 daemon 只遍历该连接持有的 topic。对每个 topic 先回收槽归属并清除该连接的等待位，再推进门铃、检查等待者并按需兜底唤醒，最后释放引用。即使没有回收到写槽，仍保留兜底唤醒，以覆盖写者已切换 active 槽但未敲门铃的情况。`plx_topic_stats.waiters` 统计等待位图，`notifications` 和 `wakes` 同值，都是发布者调用唤醒的次数，不含断连兜底。

发布端复制“应用 payload → 共享槽”，接收端复制“共享槽 → 本地回调缓冲区”。当前不含应用缓冲区 loan，也不宣称端到端零拷贝。回调内不得调用 `plx_unsubscribe` 或 `plx_close`；回调内重入或跨线程并发 `plx_poll` 返回 `PLX_ERR_BUSY`，其他线程也不得与同一上下文的 poll 并发执行 unsubscribe/close。

## 7. 生命周期

- `plx_close` 释放本地订阅绑定、所有 topic 映射和 arena fd；
- 客户端不得 `shm_unlink` 全局 arena；
- daemon 正常退出只清理自己创建的控制 socket 和 arena；关闭锁描述符释放锁，但不删除锁文件，以免并发实例锁住不同 inode；
- daemon 重启视为新实例：清理旧名称并重新分配，不恢复旧 topic；
- topic 引用归零后区域进入空闲链表并可复用；客户端按 `generation` 拒绝复用后的陈旧映射；
- 已映射客户端在 daemon 异常退出后可能暂时继续访问旧页，但这不是受支持的恢复语义。

## 8. 当前限制

- arena 默认 1 GiB，64 位平台可调整到 8 GiB，最多 65536 个活动记录；
- 单 topic 订阅数不再有固定槽位上限；单进程单上下文最多 64 个订阅；
- 空闲区域只复用，不主动缩容、不整理碎片；
- 不支持 daemon 崩溃恢复；客户端异常退出由 daemon 在断连时清等待位并回收 claim，但不做租约或死亡检测；
- 发布与订阅路径都已无 `flock`；等待位图由 daemon 在断连时清位，不存在计数残留；
- 多发布者预留后若被长期挂起，它占用的槽在绕环后会被其他写者绕开；若 ring 只剩被占用槽，
  `plx_pub` 返回 `PLX_ERR_BUSY` 而不是阻塞；崩溃写者的槽归属由 daemon 断连回收；
- 当前只做 topic 门铃、发布者直唤、cache line 隔离和 payload-only slot；未做全局忙轮询、per-publisher lane、DPDK、eBPF 或 loan API；
- 发布线程承担直唤系统调用成本；单 topic 的高扇出和多 topic 同时高频发布都可能增加唤醒开销；
- 性能数据来自本机容器实测（见 `doc/verification.md`），尚无 GitHub Action 压测证据；不能引用设计会话中的理论延迟作为本项目实测值；
- 共享 ring 不支持跨节点，daemon 也不是跨节点转发进程；
- 回调内禁止 close 和 unsubscribe；回调内重入或并发 `plx_poll` 返回 `PLX_ERR_BUSY`。

## 9. 后续优化方向（仅记录，不实现）

- 订阅者缓存批量唤醒、NUMA/huge page 和页预分配策略；
- 带租约的订阅者回收、daemon 元数据持久化和安全恢复；
- eBPF 只作为控制面/网络可观测性参考，不能加速本地共享 ring 的用户态复制；
- DPDK 只在未来 NIC/跨节点数据面评估，不是本机共享内存前置依赖。

## 10. 验收建议

GitHub Action 编译单一配置并运行 `script/run_demo.sh`。Linux 实机应验证：

1. daemon 单例和重复启动；
2. RX 在单个上下文中 init/subscribe 两个 topic、TX 同大小 init/pub，分别收到精确 `hello` 和 `world`；
3. 未 init 发布/订阅返回 `PLX_ERR_NOTFOUND`；
4. 相同 topic 不同 `max_size` 返回 `PLX_ERR_INVAL`；
5. 多 topic 的偏移页对齐、区域不重叠、重复 init 不重置消息；
6. 多发布者、多订阅者、慢订阅者和容量边界；
7. daemon 正常/异常退出后的明确行为。

</details>
