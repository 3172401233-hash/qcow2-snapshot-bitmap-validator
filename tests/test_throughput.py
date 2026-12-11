import unittest

from bitmap_validator.simulator import Simulator, SimulatorConfig


def run_equivalent_workload(config: SimulatorConfig, *, snapshots: bool) -> Simulator:
    """Same write/backup workload, with or without snapshots and merge."""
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
            sim.guest_write("vm-a", block, bytes([cycle + 2]) * config.block_size)
        sim.complete_backup(job)
        if snapshots and cycle == 1:
            sim.delete_active_snapshot("vm-a")
    return sim


class ThroughputTests(unittest.TestCase):
    def setUp(self):
        self.config = SimulatorConfig(num_blocks=256, seed=7)

    def test_snapshot_workload_keeps_75_percent_throughput(self):
        plain = run_equivalent_workload(self.config, snapshots=False)
        snapshotted = run_equivalent_workload(self.config, snapshots=True)

        plain_bytes = sum(
            image.block_count * self.config.block_size
            for image in plain.images
        )
        snap_bytes = sum(
            image.block_count * self.config.block_size
            for image in snapshotted.images
        )
        plain_cost = (
            plain.total_transfer_cost("vm-a")
            + plain.total_structural_cost("vm-a")
        )
        snap_cost = (
            snapshotted.total_transfer_cost("vm-a")
            + snapshotted.total_structural_cost("vm-a")
        )
        plain_tput = plain_bytes / plain_cost
        snap_tput = snap_bytes / snap_cost
        ratio = snap_tput / plain_tput
        self.assertGreaterEqual(
            ratio,
            self.config.min_throughput_ratio,
            f"snapshot throughput ratio {ratio:.3f} below 75%",
        )
        self.assertEqual(snapshotted.duplicate_transmissions, 0)
        self.assertEqual(snapshotted.missed_changed_blocks, 0)


if __name__ == "__main__":
    unittest.main()
