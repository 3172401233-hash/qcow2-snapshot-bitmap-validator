"""Pre-built concurrency scenarios used by the validator test suite."""

from __future__ import annotations

import time

from .job import JobState
from .simulator import Simulator, SimulatorConfig


def measure_baseline(config: SimulatorConfig) -> tuple[Simulator, dict[str, float]]:
    """No-snapshot, no-concurrency backup as the throughput baseline."""
    sim = Simulator(config)
    disk = sim.add_disk("baseline-disk")
    for block in range(disk.num_blocks):
        sim.guest_write(
            "baseline-disk", block, bytes([block % 256]) * config.block_size
        )
    started = time.perf_counter()
    job = sim.start_backup("baseline-disk")
    image = sim.complete_backup(job)
    elapsed = time.perf_counter() - started
    return sim, {
        "bytes": image.block_count * config.block_size,
        "elapsed": max(elapsed, 1e-9),
        "image": image,
    }


def run_concurrent_workload(
    config: SimulatorConfig,
    *,
    with_merge: bool = True,
    with_migration: bool = True,
    inject_failure: bool = True,
) -> Simulator:
    """Interleave backups, guest writes, snapshot merge and migration.

    Two disks participate: ``vm-a`` runs all structural operations while
    ``vm-b`` only receives guest writes, proving unrelated VMs keep their I/O.
    """
    sim = Simulator(config)
    disk_a = sim.add_disk("vm-a")
    disk_b = sim.add_disk("vm-b")

    for block in range(disk_a.num_blocks):
        sim.guest_write("vm-a", block, b"\x01" * config.block_size)
    first = sim.start_backup("vm-a")
    sim.complete_backup(first)

    sim.snapshot("vm-a")
    # Incremental backup concurrent with ongoing guest writes.
    incr = sim.start_incremental_backup("vm-a")
    for block in range(0, disk_a.num_blocks, 3):
        sim.guest_write("vm-a", block, b"\x02" * config.block_size)
        sim.guest_write("vm-b", block % disk_b.num_blocks,
                        b"\x09" * config.block_size)
        sim.unrelated_vm_writes_during_ops += 1
    incr_image = sim.complete_backup(incr)
    assert set(incr_image.blocks) == set(range(0, disk_a.num_blocks, 3))

    if with_merge:
        sim.snapshot("vm-a")
        merge_job = sim.start_incremental_backup("vm-a")
        # Writes during the backup, plus a snapshot delete in the middle.
        for block in range(1, disk_a.num_blocks, 4):
            sim.guest_write("vm-a", block, b"\x03" * config.block_size)
        for block in range(2, disk_a.num_blocks, 4):
            sim.guest_write("vm-a", block, b"\x04" * config.block_size)
            sim.guest_write("vm-b", block % disk_b.num_blocks,
                            b"\x0a" * config.block_size)
            sim.unrelated_vm_writes_during_ops += 1
        merge_image = sim.complete_backup(merge_job)
        # The delete was gated while the backup pin was alive; once released
        # the queued structural operation finalizes immediately.
        plan = sim.delete_active_snapshot("vm-a")
        assert plan.get("finalized")
        assert merge_image.committed

    if with_migration:
        sim.snapshot("vm-a")
        mig_job = sim.start_incremental_backup("vm-a")
        for block in range(0, disk_a.num_blocks, 5):
            sim.guest_write("vm-a", block, b"\x05" * config.block_size)
        pre_migration_chain = disk_a.chain
        sim.migrate("vm-a")
        # Pinned backup keeps reading the source chain after cut-over.
        assert mig_job.pin is not None
        assert mig_job.pin.chain is pre_migration_chain
        for block in range(1, disk_a.num_blocks, 5):
            sim.guest_write("vm-a", block, b"\x06" * config.block_size)
        sim.complete_backup(mig_job)

    # Old job must not be able to mutate the new bitmap.
    sim.snapshot("vm-a")
    successor = sim.start_incremental_backup("vm-a")
    sim.guest_write("vm-a", 0, b"\x07" * config.block_size)
    rejected = sim.attempt_stale_bitmap_write("vm-a", "job-1", 7)
    assert rejected is False
    sim.complete_backup(successor)

    if inject_failure:
        failed = sim.start_backup("vm-a", fail_after=4)
        try:
            sim.complete_backup(failed)
        except RuntimeError:
            pass
        assert failed.state is JobState.FAILED
        # A fresh job must be bindable immediately after the failure.
        recovery = sim.start_incremental_backup("vm-a")
        sim.complete_backup(recovery)

    return sim
