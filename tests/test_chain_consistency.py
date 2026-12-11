import unittest

from bitmap_validator.disk import SnapshotChain, StructuralBusyError


class ChainConsistencyTests(unittest.TestCase):
    def setUp(self):
        self.chain = SnapshotChain("disk-a", num_blocks=8, block_size=16)
        for block in range(8):
            self.chain.write_block(block, bytes([block]) * 16)

    def test_snapshot_delete_is_gated_while_pin_held(self):
        self.chain.create_snapshot()  # top=1
        for block in range(8):
            self.chain.write_block(block, bytes([100 + block]) * 16)
        pin = self.chain.acquire_read_pin()
        with self.assertRaises(StructuralBusyError):
            self.chain.begin_delete_snapshot(self.chain.active_top_layer)
        # Guest I/O and reads still work while the delete is blocked.
        self.chain.write_block(0, b"\x55" * 16)
        self.assertEqual(pin.read_block(0), b"\x55" * 16)
        pin.release()

    def test_coalesce_preserves_logical_content_after_pin_release(self):
        self.chain.create_snapshot()
        for block in range(8):
            self.chain.write_block(block, bytes([100 + block]) * 16)
        pin = self.chain.acquire_read_pin()
        expected = {block: pin.read_block(block) for block in range(8)}
        pin.release()
        plan = self.chain.begin_delete_snapshot(self.chain.active_top_layer)
        while self.chain.coalesce_one_block(plan) is not None:
            pass
        self.assertTrue(plan.get("finalized"))
        self.assertEqual(self.chain.active_top_layer, 0)
        # Logical content unchanged after merge.
        for block in range(8):
            self.assertEqual(self.chain.read_latest(block), expected[block])

    def test_cannot_merge_while_wrong_layer(self):
        self.chain.create_snapshot()
        with self.assertRaises(StructuralBusyError):
            self.chain.begin_delete_snapshot(0)

    def test_migration_cutover_keeps_old_pins_on_source(self):
        pin = self.chain.acquire_read_pin()
        source = self.chain
        target = source.begin_migration()
        for block in range(8):
            source.migrate_one_block(target, block)
        # Post-start write on source must be re-synced.
        source.write_block(3, b"\xee" * 16)
        source.migrate_one_block(target, 3)
        new_chain = source.cut_over_migration()
        self.assertIsNot(new_chain, source)
        self.assertTrue(source.logical_equals(new_chain))
        # Old pin keeps reading source bytes, new chain serves new readers.
        self.assertEqual(pin.read_block(3), b"\xee" * 16)
        self.assertEqual(new_chain.read_latest(3), b"\xee" * 16)
        pin.release()

    def test_concurrent_writes_never_land_in_old_layers(self):
        self.chain.create_snapshot()
        pin = self.chain.acquire_read_pin()
        top = pin.top_layer
        self.chain.write_block(2, b"\x77" * 16)
        self.assertEqual(pin.read_block(2), b"\x77" * 16)
        pin.release()
        self.assertGreaterEqual(self.chain.active_top_layer, top)


if __name__ == "__main__":
    unittest.main()
