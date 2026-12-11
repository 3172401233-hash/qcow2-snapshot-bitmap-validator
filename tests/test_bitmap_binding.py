import unittest

from bitmap_validator.bitmap import BitmapRegistry, BitmapState, StaleBitmapAccess
from bitmap_validator.disk import DiskVersion


class BitmapBindingTests(unittest.TestCase):
    def setUp(self):
        self.registry = BitmapRegistry()
        self.bm = self.registry.bind(
            "bm-1", "job-1", "disk-a", 1, DiskVersion(0)
        )

    def test_owner_can_mark_and_clearing_preserves_redirty(self):
        self.bm.mark_dirty(5, "job-1")
        self.bm.mark_dirty(3, "job-1")
        self.bm.begin_clear("job-1")
        # Concurrent write while the clear is in flight.
        self.bm.mark_dirty(9, "job-1")
        self.bm.mark_dirty(5, "job-1")
        cleared = self.bm.end_clear("job-1", {3, 5, 9})
        # Block 3 was never redirtied and clears; 5 and 9 survive.
        self.assertEqual(cleared, {3})
        self.assertEqual(self.bm.dirty, {5, 9})

    def test_stale_job_cannot_touch_new_bitmap(self):
        with self.assertRaises(StaleBitmapAccess):
            self.bm.mark_dirty(7, "job-old")

    def test_only_one_active_bitmap_per_disk(self):
        with self.assertRaises(StaleBitmapAccess):
            self.registry.bind("bm-2", "job-2", "disk-a", 1, DiskVersion(1))

    def test_failed_bitmap_abandoned_and_never_finalized(self):
        self.bm.abandon("job-1")
        self.assertIs(self.bm.state, BitmapState.ABANDONED)
        with self.assertRaises(StaleBitmapAccess):
            self.bm.finalize("job-1")
        # A replacement can now bind.
        successor = self.registry.bind(
            "bm-2", "job-2", "disk-a", 2, DiskVersion(2)
        )
        self.assertEqual(successor.owner_job_id, "job-2")

    def test_guest_write_route_ignores_finalized_bitmap(self):
        self.registry.release(self.bm)
        self.assertFalse(self.registry.route_guest_write("disk-a", 3))


if __name__ == "__main__":
    unittest.main()
