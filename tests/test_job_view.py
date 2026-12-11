import unittest

from bitmap_validator.simulator import Simulator, SimulatorConfig


class JobViewTests(unittest.TestCase):
    def test_image_bytes_match_pinned_view_without_late_writes(self):
        config = SimulatorConfig(num_blocks=32)
        sim = Simulator(config)
        disk = sim.add_disk("vm-a")
        for block in range(disk.num_blocks):
            sim.guest_write("vm-a", block, bytes([block]) * config.block_size)
        job = sim.start_backup("vm-a")
        # No writes after the pin is acquired: image must equal pin bytes.
        image = sim.complete_backup(job)
        mismatches = sim.verify_image_view_consistency(
            image, job.pinned_logical_top, job.pinned_chain
        )
        self.assertEqual(mismatches, [])
        for block, data in image.blocks.items():
            self.assertEqual(
                data,
                job.pinned_chain._read_at(job.pinned_logical_top, block),
            )


if __name__ == "__main__":
    unittest.main()
