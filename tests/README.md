# 回归测试

`tests/` 提供可长期保留的确定性回归用例与一键入口；临时材料、日志和对照树仍在工作区 `tmp/`。

```sh
sh tests/run_regress.sh      # 任一用例失败时以非零状态退出
```

`tests/Makefile` 会构建一份**仅测试使用**的库（定义 `PLX_TEST_HOOKS`），暴露写者停顿钩子
`plx_test_hook(stage, position)`，用于确定性地构造多写者时序；正式构建不定义该宏，钩子在编译期消失。

| 用例 | 覆盖 |
| --- | --- |
| `regress_writers reserved_pause` | 写者预留后暂停，其他写者绕环覆盖；恢复后必须换位置重试，不得覆盖新数据 |
| `regress_writers out_of_order` | 槽位提交后暂停的写者晚完成，`committed_pos` 不得倒退，读者保持较新位置 |
| `regress_writers kill_writer` | 独占槽位期间 `SIGKILL`，daemon 断连回收 claim 后连续发布全部成功 |
| `regress_writers lengths` | 0/1/7/8/9/63/64/4095/4096 字节载荷的完整性与长度 |
| `regress_writers last_sample` | 最后已提交样本不被绕回覆盖；无可用槽时有界 `PLX_ERR_BUSY` 且最后值仍可读；回收后恢复 |
| `regress_writers leak_advance` | 完成槽位但未推进 `committed_pos` 就被杀，daemon 必须补推进，消息不泄漏 |
| `regress_writers half_written` | 占槽后被杀，半写槽绝不能被提升为最新值 |
| `regress_writers wake_fallback` | 推进后、置 dirty 前被杀，断连兜底唤醒仍让等待者收到消息 |
| `regress_waiters waiters` | 断连清位、混合存活/死亡、连接 ID 复用后仍能收到发布、发布者存活时残留归零 |
| `regress_waiters dual` | 双 topic 各自置位（阻塞时两个 topic 的 `waiters` 都为 1），仅发布非首个 topic 立即唤醒，全部归零 |
| `regress_waiters reentry` | 回调内重入 `plx_poll` 被拒绝（`PLX_ERR_BUSY`） |
| `regress_waiters concurrent` | 并发 `plx_poll` 被拒绝，且不撤销另一个阻塞 poll 的唤醒 |
| `regress_notify missed_wake` | 读者停在 pre-wait、写者死在“已推进未置 dirty”，daemon 处理完断连后放行读者，无后续发布也必须收到，且 `publishes` 不虚增 |
| `regress_notify no_topic` | 无订阅时 `plx_poll` 返回 `PLX_ERR_INVAL`；未初始化 topic 的订阅/发布返回 `PLX_ERR_NOTFOUND` |
| `regress_notify business_error` | 大小不一致等业务错误不得破坏连接，上下文仍可发布和订阅 |
| `regress_notify timeout` | 300 ms 超时返回 0 且确实等待；发布后立即唤醒；等待位归零 |
| `regress_notify poll_return` | 已交付一条后 `plx_poll(-1)` 必须立即返回，不得继续阻塞 |
| `regress_notify slow_resubscribe` | 慢读绕环取最新完整值；退订重订不读历史；新发布仍可收到 |
| `regress_fanout` | `FANOUT_N`（默认 150）个独立订阅进程同步就绪，发布最终序号后每个进程实际收到、完整性校验通过，且 `final_seq` 与发布者一致 |

脚本另外检查 daemon 日志中的 `reclaimed_slots`，确认崩溃写者的 claim 确实被回收；
扇出阶段会校验每个订阅进程的 `final_seq` 与发布者一致、非空、完整性无错，
任一订阅进程非零退出、daemon 中途退出或 `FANOUT_N` 非法都会让脚本以非零状态结束。
产物位于 `tests/build/`，由 `make -C tests clean` 清理，不属于提交内容。

页大小假设：容量由 `(round_up_page(topic_size) - sizeof(ring)) / sizeof(slot)` 推导，
`slow_resubscribe` 使用 65536 区域、扇出使用 4194304 区域，都是按 **4 KiB 页** 计算的槽数
（分别约 15 与 1019 槽）；在更大页大小的系统上槽数会更少，绕环用例仍然成立但边界数值不同。

带 sanitizer 运行时（构建与运行使用同一组环境变量，避免脚本内 clean 后重编成默认配置）：

```sh
CFLAGS='-std=c11 -O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer' \
LDFLAGS='-fsanitize=address,undefined' \
UBSAN_OPTIONS=halt_on_error=1 ASAN_OPTIONS=detect_leaks=1 \
FANOUT_N=8 sh tests/run_regress.sh
```

构建日志保留在 `tests/build.log`；可用 `ldd tests/build/bin/regress_notify | grep -E 'asan|ubsan'`
确认 sanitizer 已链接。
