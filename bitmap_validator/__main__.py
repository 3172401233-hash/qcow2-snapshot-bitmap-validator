"""Command-line entry: run the full validation and print a report."""

from __future__ import annotations

import argparse
import unittest

from .scenarios import measure_baseline, run_concurrent_workload
from .simulator import Simulator, SimulatorConfig


def _equivalent_workload(config: SimulatorConfig, *, snapshots: bool):
    sim = Simulator(config)
    disk = sim.add_disk("vm-a")
    for block in range(disk.num_blocks):
        sim.guest_write("vm-a", block, b"\x01" * config.block_size)
    sim.complete_backup(sim.start_backup("vm-a"))
    for cycle in range(3):
        if snapshots:
            sim.snapshot("vm-a")
        job = sim.start_incremental_backup("vm-a")
        for block in range(cycle, disk.num_blocks, 4):
            sim.guest_write(
                "vm-a", block, bytes([cycle + 2]) * config.block_size
            )
        sim.complete_backup(job)
        if snapshots and cycle == 1:
            sim.delete_active_snapshot("vm-a")
    return sim


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--blocks", type=int, default=256)
    parser.add_argument("--seed", type=int, default=20261212)
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()

    if args.self_test:
        suite = unittest.defaultTestLoader.discover("tests")
        result = unittest.TextTestRunner(verbosity=2).run(suite)
        return 0 if result.wasSuccessful() else 1

    config = SimulatorConfig(num_blocks=args.blocks, seed=args.seed)
    _, baseline = measure_baseline(config)
    plain = _equivalent_workload(config, snapshots=False)
    snapshotted = _equivalent_workload(config, snapshots=True)
    sim = run_concurrent_workload(config)

    plain_cost = (
        plain.total_transfer_cost("vm-a")
        + plain.total_structural_cost("vm-a")
    )
    snap_cost = (
        snapshotted.total_transfer_cost("vm-a")
        + snapshotted.total_structural_cost("vm-a")
    )
    plain_bytes = sum(
        image.block_count * config.block_size for image in plain.images
    )
    snap_bytes = sum(
        image.block_count * config.block_size
        for image in snapshotted.images
    )
    throughput_ratio = (snap_bytes / snap_cost) / (plain_bytes / plain_cost)

    report = sim.report(
        baseline_bytes=baseline["bytes"],
        backup_bytes=baseline["bytes"],
        baseline_cost=baseline["image"].block_count,
        backup_cost=baseline["image"].block_count,
    )
    print("=== qcow2 snapshot / dirty-bitmap concurrency validation ===")
    for name, ok, detail in report.checks:
        print(f"[{'PASS' if ok else 'FAIL'}] {name} {detail}".rstrip())
    print(f"[{'PASS' if throughput_ratio >= config.min_throughput_ratio else 'FAIL'}] "
          f"throughput-ratio={throughput_ratio:.3f} "
          f"(floor {config.min_throughput_ratio:.2f})")
    print("--- counters ---")
    for key, value in report.counters.items():
        print(f"{key}: {value}")
    print(f"stale_access_rejected: {sim.stale_access_rejected}")
    print(f"unrelated_vm_writes_serviced: {sim.unrelated_vm_writes_during_ops}")
    ok = report.ok and throughput_ratio >= config.min_throughput_ratio
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
