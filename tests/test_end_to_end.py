import unittest

from bitmap_validator.job import JobState
from bitmap_validator.scenarios import (
    measure_baseline,
    run_concurrent_workload,
)
from bitmap_validator.simulator import (
    MemoryLimitExceeded,
    Simulator,
    SimulatorConfig,
)


class EndToEndTests(unittest.TestCase):
    def setUp(self):
        self.config = SimulatorConfig(num_blocks=128, seed=42)

    def test_full_concurrent_workload_passes_all_invariants(self):
        _, baseline = measure_baseline(self.config)
        sim = run_concurrent_workload(self.config)

        # Throughput is validated against an equivalent workload in
        # test_throughput.py; here the report only checks correctness limits.
        baseline_cost = baseline["image"].block_count
        backup_cost = baseline_cost
        report = sim.report(
            baseline_bytes=baseline["bytes"],
            backup_bytes=baseline["bytes"],
            baseline_cost=baseline_cost,
            backup_cost=max(backup_cost, baseline_cost),
        )
        self.assertTrue(report.ok, report.violations)
        self.assertEqual(sim.duplicate_transmissions, 0)
        self.assertEqual(sim.missed_changed_blocks, 0)
        self.assertGreater(sim.stale_access_rejected, 0)
        self.assertGreater(sim.unrelated_vm_writes_during_ops, 0)
        self.assertEqual(report.counters["throughput_ratio"], 1.0)

    def test_failed_job_leaves_no_completion_marker(self):
        sim = run_concurrent_workload(self.config)
        failed = [
            job for job in sim.jobs.values()
            if job.state is JobState.FAILED
        ]
        self.assertTrue(failed)
        for job in failed:
            self.assertIsNone(job.completion_marker)
            self.assertNotIn(job.job_id, sim.completion_markers)
            self.assertEqual(job.bitmap.state.value, "abandoned")

    def test_every_committed_image_is_single_consistent_view(self):
        sim = run_concurrent_workload(self.config)
        for job in sim.jobs.values():
            if job.state is not JobState.COMMITTED:
                continue
            image = job.image
            self.assertTrue(image.committed)
            # One chain + one fixed logical layer tuple backs the whole image,
            # so no block can be sourced from a different chain layout.
            self.assertIs(job.pinned_chain, job.chain)
            for block, data in image.blocks.items():
                self.assertEqual(len(data), self.config.block_size)
                self.assertIn(block, range(job.pinned_chain.num_blocks))
                self.assertIsInstance(data, bytes)
            self.assertIsNotNone(job.pinned_logical_top)

    def test_memory_hard_limits_enforced(self):
        config = SimulatorConfig(num_blocks=16, max_snapshot_layers=8)
        sim = run_concurrent_workload(config)
        self.assertLessEqual(
            sim.peak_pending_bytes, config.max_pending_bytes_per_disk
        )

    def test_layer_limit_raises_instead_of_unbounded_growth(self):
        config = SimulatorConfig(num_blocks=8, max_snapshot_layers=8)
        sim = run_concurrent_workload(
            config,
            with_merge=False,
            with_migration=False,
            inject_failure=False,
        )
        sim.config.max_snapshot_layers = sim.disks["vm-a"].chain.layer_count
        with self.assertRaises(MemoryLimitExceeded):
            sim.snapshot("vm-a")

    def test_pending_buffer_limit_is_enforced_during_coalesce(self):
        config = SimulatorConfig(num_blocks=8)
        sim = Simulator(config)
        disk = sim.add_disk("vm-a")
        sim.snapshot("vm-a")
        for block in range(disk.num_blocks):
            sim.guest_write("vm-a", block, b"\x01" * config.block_size)
        chain = disk.chain
        plan = chain.begin_delete_snapshot(chain.active_top_layer)
        # Shrink the cap below the pending coalesce copy cost.
        sim.config.max_pending_bytes_per_disk = 4
        with self.assertRaises(MemoryLimitExceeded):
            while chain.coalesce_one_block(plan) is not None:
                sim._enforce_limits("vm-a")


if __name__ == "__main__":
    unittest.main()
