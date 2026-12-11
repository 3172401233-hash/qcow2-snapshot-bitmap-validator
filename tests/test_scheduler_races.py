import unittest

from bitmap_validator.disk import StructuralBusyError
from bitmap_validator.job import JobState
from bitmap_validator.scheduler import Scheduler
from bitmap_validator.simulator import Simulator, SimulatorConfig


class SchedulerRaceTests(unittest.TestCase):
    def setUp(self):
        self.config = SimulatorConfig(num_blocks=64, seed=99)

    def _build_one_backup_disk(self):
        sim = Simulator(self.config)
        disk = sim.add_disk("vm-a")
        for block in range(disk.num_blocks):
            sim.guest_write("vm-a", block, b"\x01" * self.config.block_size)
        sim.complete_backup(sim.start_backup("vm-a"))
        sim.snapshot("vm-a")
        job = sim.start_incremental_backup("vm-a")
        return sim, job

    def test_interleaved_writes_merges_and_stale_access(self):
        sim, job = self._build_one_backup_disk()

        def write_step(block):
            def _step():
                sim.guest_write("vm-a", block, b"\x02" * self.config.block_size)
            return _step

        def stale_step(block):
            def _step():
                sim.attempt_stale_bitmap_write("vm-a", "job-1", block)
            return _step

        def gated_merge_step():
            def _step():
                sim.snapshot("vm-a")
                try:
                    sim.delete_active_snapshot("vm-a")
                except StructuralBusyError:
                    sim.queued_merge = True
            return _step

        ordered = [write_step(b) for b in range(0, 32, 2)]
        ordered.extend(stale_step(b) for b in range(1, 9))
        ordered.append(gated_merge_step())
        ordered.append(lambda: sim.complete_backup(job))
        if getattr(sim, "queued_merge", False):
            ordered.append(lambda: sim.delete_active_snapshot("vm-a"))
        Scheduler(seed=self.config.seed).run_interleaved({"main": ordered})

        self.assertIs(job.state, JobState.COMMITTED)
        self.assertEqual(sim.duplicate_transmissions, 0)
        self.assertEqual(sim.missed_changed_blocks, 0)
        self.assertEqual(sim.stale_access_rejected, 8)
        self.assertEqual(set(job.image.blocks), set(range(0, 32, 2)))

    def test_random_interleaving_never_drops_or_duplicates(self):
        for seed in range(20):
            config = SimulatorConfig(num_blocks=48, seed=seed)
            sim = Simulator(config)
            disk = sim.add_disk("vm-a")
            for block in range(disk.num_blocks):
                sim.guest_write("vm-a", block, b"\x01" * config.block_size)
            sim.complete_backup(sim.start_backup("vm-a"))
            sim.snapshot("vm-a")
            job = sim.start_incremental_backup("vm-a")

            def writer(block):
                def _step():
                    sim.guest_write(
                        "vm-a", block, b"\x03" * config.block_size
                    )
                return _step

            def stale(block):
                def _step():
                    sim.attempt_stale_bitmap_write("vm-a", "job-1", block)
                return _step

            tasks = {
                "writer": [writer(b) for b in range(0, 24, 3)],
                "stale": [stale(b) for b in range(2, 10)],
                "closer": [lambda: sim.complete_backup(job)],
            }
            Scheduler(seed=seed).run_interleaved(tasks)
            self.assertIs(job.state, JobState.COMMITTED)
            self.assertEqual(sim.missed_changed_blocks, 0)
            self.assertEqual(sim.duplicate_transmissions, 0)
            self.assertGreater(sim.stale_access_rejected, 0)


if __name__ == "__main__":
    unittest.main()
