# 验证记录

## 代码与环境

- 验证对象：库代码提交 `354d3602cc1733d5cc537c3b434fb5d7ee413220`；本记录所在的提交只新增测试、验证文档并调整演示提示，不修改库代码。
- 环境：Linux `6.8.0-111-generic`，16 vCPU，GCC 15.2.0，x86_64；验证日期 2026-11-16。
- 说明：以下命令都在工作区根目录执行，`build/` 不作为提交内容。

## 两后端构建与 demo

### epoll

```sh
make clean && make debug CC=gcc \
  CFLAGS='-std=c11 -O0 -g3 -Wall -Wextra -Wpedantic -Werror -fPIC -pthread' \
  LDFLAGS='-Wl,--fatal-warnings'
sh script/run_demo.sh
```

构建结果：`0 warning`，生成 `build/lib`、`build/bin`。demo 输出：

```text
procRX: subscribed to demo.basic
procRX: topic=demo.basic, received=5 bytes, valid=yes
procTX: topic=demo.basic, published=5 bytes
Plexus demo passed.
```

### shared memory

```sh
make clean && make debug CC=gcc \
  CPPFLAGS='-DPLX_BACKEND=PLX_BACKEND_IO_URING' \
  CFLAGS='-std=c11 -O0 -g3 -Wall -Wextra -Wpedantic -Werror -fPIC -pthread' \
  LDFLAGS='-Wl,--fatal-warnings'
sh script/run_demo.sh
```

构建结果：`0 warning`。demo 输出与上一节相同，最后一行同样为 `Plexus demo passed.`；脚本提示不再声称“shared-memory demo”，因此两种后端都能使用同一提示。

## topic 扩容测试

```sh
script/test_shm_topic_growth.sh
```

脚本构建 shared memory 后端，并为每个边界值启动独立的 `plexusd`，运行 `test/shm_topic_growth.c`。实际输出：

```text
N=257 init=ok repeat=ok diff_size=ok pubsub=3
N=769 init=ok repeat=ok diff_size=ok pubsub=3
N=1025 init=ok repeat=ok diff_size=ok pubsub=3
N=1537 init=ok repeat=ok diff_size=ok pubsub=3
shared-memory topic growth tests passed.
```

覆盖内容：

- `257` 和 `769`：验证解除全局 256 topic 限制后，超过旧上限仍能初始化并收发。
- `1025`：跨越初始 1024 条记录/索引容量，触发动态记录数组和哈希索引扩容。
- `1537`：跨越索引 75% 负载阈值，触发第二次哈希索引重建。
- 每个规模都初始化全部 topic，并对首、中、尾 topic 重复 init（相同大小成功）、使用不同 `max_size`（必须返回 `PLX_ERR_INVAL`），再执行一次真实 `plx_pub`/`plx_subscribe`/`plx_poll`。
- 原始日志由脚本写入 `build/test-logs/test-<N>.log` 和 `build/test-logs/plexusd-<N>.log`；`build/` 已在 `.gitignore` 中，不作为提交内容。

## 未覆盖范围

本验证覆盖编译、demo、动态 topic 扩容和基本收发，不覆盖多进程长时间并发、异常退出/崩溃恢复、恶意客户端、`mmap/flock` 故障注入或生产容量验收；这些仍以 `doc/known-limitations.md` 为准。

## v3 优化后的补充回归（待 Linux 环境执行）

本次共享协议升级为 v3，必须重启 daemon 和全部客户端。除上述基础测试外，还应补充：

1. **运行态不唤醒**：订阅者持续消费时记录 futex 系统调用计数，确认发布者不发送无意义唤醒；订阅者空转进入等待后仍能收到下一条消息。
2. **等待/超时边界**：分别执行 `poll(0)`、有限超时和无限等待，覆盖消息恰好在睡前二次检查前后到达的竞态。
3. **零长度与最大 payload**：验证 `len=0`、`len=4096` 以及超限拒绝；回调 topic 仍等于完整订阅字符串，payload 指针只在回调期间使用。
4. **多发布者交错**：两个及以上发布者持续写入，校验提交顺序、订阅游标与固定容量背压；单独记录前序发布者被暂停时的队首阻塞现象。
5. **基准对照**：同机、同 payload、同发布/订阅数量比较优化前后版本，报告 pps、CPU、p50/p99/max 和 futex 次数，不把未运行版本标记为性能提升。
