# 设计说明：并发 dirty bitmap 与快照链一致性

## 1. 问题失效模式与根因

| 失效现象 | 根因 | 本框架的防御 |
| --- | --- | --- |
| 旧 bitmap 已记录的块再次变化，却被新任务当作已备份 | bitmap 被多个任务共享，缺少属主与代次校验 | bitmap 不可变绑定 `(job_id, snapshot_generation, disk_version)`，非属主写入抛 `StaleBitmapAccess` |
| 迟到 bitmap 写入重置新任务进度 | 已结束任务仍能修改活动 bitmap | 活动 bitmap 唯一；finalized/abandoned 后任何修改被拒绝，并计入 `stale_access_rejected` |
| 合并期间读内容一半来自上层、一半来自底层 | 读取过程中链结构发生变化，层元组不固定 | 备份开始即获取 `ReadPin`，固定逻辑层元组；结构删除在 pin 存活时被门控 |
| 并发写在清除窗口中被永久遗漏 | 清除与置位非原子 | 两阶段清除：`begin_clear` 后到达的 redirty 受保护，`end_clear` 不会清掉它们 |
| 失败任务留下可误用的完成标记 | 标记先于镜像密封写入，或失败路径不清理 | 镜像先 `seal()`，之后才写 `completion_marker`；失败路径置 bitmap 为 `ABANDONED`、镜像与标记均清空 |
| 块重复传输 | 同一作业对同一块多次走网络路径 | `transmitted` 集合保证每块最多传输一次；重扫只通过同一 pin 就地刷新镜像，不重复计费 |

## 2. 单一一致磁盘视图

`SnapshotChain.acquire_read_pin()` 在备份开始时捕获
`(chain, logical_top_layer)`。

- 合并（删除活动快照）只允许在没有读 pin 时启动；有 pin 时
  `begin_delete_snapshot` 抛 `StructuralBusyError`，对应真实守护进程把删除
  请求排队等待备份视图释放。
- 合并完成时通过 `_logical_to_physical` 重定向逻辑层号，旧 pin 即使仍存活，
  读到的逻辑字节也保持不变。
- 块迁移先构建完整目标链，逐块再同步迁移期间的新写，最后一次性 cut-over；
  cut-over 前的 pin 继续引用源链，新读者使用目标链。

因此单次备份镜像的所有块都来自同一个不可变视图，不会跨层、跨链、跨代次混合。

## 3. 不遗漏并发写

1. `Simulator` 为每块磁盘维护写台账 `_WriteLedger`，记录上一个备份边界后
   所有变化块，作为独立于 bitmap 的 ground truth。
2. 备份作业 `drain()` 先传输当前脏块，再循环 `final_rescan()`，直到一轮
   rescan 没有新块，捕获传输期间被再次写脏的块。
3. `end_clear` 保留清除窗口内的 redirty；提交后仍脏的块代表严格晚于本备份
   视图的写，通过 `carried_over_dirty` 交给下一周期 bitmap。
4. 提交时用台账断言 `changed - image_blocks - carried == 空集`，
   否则直接抛出遗漏错误并累加 `missed_changed_blocks`。

## 4. 失败语义

- `BackupJob.fail()` 释放 pin、bitmap 置 `ABANDONED`、丢弃未密封镜像、
  清空 `completion_marker`。
- 被放弃的 bitmap 无法再 finalize（`BitmapState.ABANDONED` 拒绝一切修改）。
- 注册表立即允许新作业绑定新 bitmap，恢复路径有测试覆盖。

## 5. 吞吐模型

墙钟时间在 CI 中不稳定，框架采用确定性成本模型：

- `transfer_steps`：实际块传输步数，每块每次作业只计一次；
- `structural_overhead_steps`：合并/迁移触发的额外重读步数；
- 吞吐 = 传输字节 / 总成本；
- 对比相同写负载下“无快照”与“带快照+合并”两条路径，要求比值 >= 0.75。

## 6. 内存硬上限

`SimulatorConfig` 中的上限在每次结构操作和作业推进时由 `_enforce_limits`
强制校验，超限抛 `MemoryLimitExceeded`，而不是继续增长：

- `max_bitmaps_per_disk`
- `max_snapshot_layers`
- `max_pins_per_disk`
- `max_pending_jobs`
- `max_pending_bytes_per_disk`（作业在途镜像 + 待完成合并副本）

## 7. 未受影响虚拟机 I/O

所有结构门控只作用于参与操作的磁盘。场景中 `vm-b` 在 `vm-a` 备份、合并、
迁移期间持续接收写，计数 `unrelated_vm_writes_during_ops` 证明其 I/O 不被
阻塞。

## 8. 测试索引

| 测试文件 | 覆盖内容 |
| --- | --- |
| `tests/test_bitmap_binding.py` | 三元组绑定、陈旧访问拒绝、两阶段清除、失败 bitmap 不可 finalize |
| `tests/test_chain_consistency.py` | pin 门控、合并后逻辑内容一致、迁移 cut-over 后旧 pin 读源链 |
| `tests/test_end_to_end.py` | 全并发工作负载、无重复无遗漏、失败无标记、内存与层数硬上限 |
| `tests/test_job_view.py` | 无后写时镜像字节与 pin 视图完全一致 |
| `tests/test_throughput.py` | 对等负载下吞吐 >= 基线 75% |
| `tests/test_scheduler_races.py` | 20 个随机种子交错、迟到写入拒绝、合并门控、零遗漏零重复 |
