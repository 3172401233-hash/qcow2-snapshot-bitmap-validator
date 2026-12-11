# qcow2-snapshot-bitmap-validator

并发安全的 qcow2 dirty bitmap / 快照链模拟与验证框架。它复现增量备份、
快照删除（块合并）和块迁移同时发生时的竞态窗口，并验证以下不变量始终成立：

- 每个 bitmap 只绑定一个有效备份任务、一个快照链代次和一个磁盘版本；
- 旧任务无法修改新 bitmap，也无法重置新任务进度；
- 一次备份对应单一一致的虚拟磁盘内容，合并/迁移不会让已读块来源变化；
- 已变化块零遗漏、块重复传输为零；
- 失败任务不留下可被误用的完成标记；
- 备份吞吐不低于无快照基线的 75%；
- bitmap、快照层、读 pin、待提交任务均有内存硬上限；
- 未参与结构操作的虚拟机 I/O 不被阻塞。

## 运行

零第三方依赖，标准库即可运行（Python 3.10+）：

```bash
python3 -m unittest discover -s tests -v
python3 -m bitmap_validator            # 打印验证报告
python3 -m bitmap_validator --self-test
```

## 模块

- `bitmap_validator/disk.py`：CoW 快照链、不可变读视图（ReadPin）、
  块合并与块迁移的读代次固定和结构门控。
- `bitmap_validator/bitmap.py`：绑定
  `(job, snapshot_generation, disk_version)` 三元组的 bitmap、陈旧访问拒绝、
  两阶段清除以保留并发 redirty。
- `bitmap_validator/job.py`：增量备份作业，固定读视图、提交前重扫、
  两阶段提交、失败即放弃 bitmap 且不写完成标记。
- `bitmap_validator/scheduler.py`：带种子的确定性单线程交错调度器，
  可复现所有竞态窗口。
- `bitmap_validator/simulator.py`：编排、写台账（ground truth）、
  内存硬上限核算与验收报告。
- `bitmap_validator/scenarios.py`：基线测量与完整并发工作负载。

## 设计映射

见 [`docs/design.md`](docs/design.md)，其中逐条对应任务描述里的失效模式、
防御机制和测试位置。
