"""Dirty bitmaps with strict (job, snapshot-generation, disk-version) binding.

A bitmap is *not* a shared, mutable bag of bits. Every bitmap is created for
exactly one valid backup job and records the identity of the snapshot chain
generation and logical disk version it was bound to. Three failure classes
from the task statement are rejected here:

* a late write/clear arriving from an older job after a new bitmap took over
  raises :class:`StaleBitmapAccess` instead of resetting new-job progress;
* clearing dirty bits is two-phase, so a block redirtied while a clear is in
  flight is preserved (no silently dropped concurrent write);
* bitmaps of failed jobs are marked ``ABANDONED`` and can never carry a
  completion marker.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum

from .disk import DiskVersion


class StaleBitmapAccess(RuntimeError):
    """A job touched a bitmap it does not own, or a finalized bitmap."""


class BitmapState(str, Enum):
    ACTIVE = "active"
    FINALIZED = "finalized"
    ABANDONED = "abandoned"


@dataclass(frozen=True)
class BitmapBinding:
    """Immutable identity tuple of a bitmap."""

    bitmap_id: str
    job_id: str
    disk_id: str
    snapshot_generation: int
    disk_version: DiskVersion


@dataclass
class Bitmap:
    binding: BitmapBinding
    state: BitmapState = BitmapState.ACTIVE
    dirty: set[int] = field(default_factory=set)
    # Blocks redirtied during an in-flight clear; never removed by that clear.
    _redirty: set[int] = field(default_factory=set)
    _clearing: bool = False
    _clear_epoch: int = 0
    _mutations: int = 0

    @property
    def bitmap_id(self) -> str:
        return self.binding.bitmap_id

    @property
    def owner_job_id(self) -> str:
        return self.binding.job_id

    def _require_owner(self, job_id: str) -> None:
        if job_id != self.binding.job_id:
            raise StaleBitmapAccess(
                f"job {job_id!r} does not own bitmap {self.bitmap_id!r} "
                f"(owner {self.binding.job_id!r})"
            )
        if self.state is not BitmapState.ACTIVE:
            raise StaleBitmapAccess(
                f"bitmap {self.bitmap_id!r} is {self.state.value}, "
                "late mutation rejected"
            )

    def mark_dirty(self, block: int, job_id: str) -> bool:
        """Owner-driven dirty marking (e.g. from a guest-write hook).

        Returns ``True`` when the bit newly flipped, ``False`` when it was
        already dirty.
        """
        self._require_owner(job_id)
        if self._clearing:
            self._redirty.add(block)
        added = block not in self.dirty
        self.dirty.add(block)
        self._mutations += 1
        return added

    def begin_clear(self, job_id: str) -> int:
        self._require_owner(job_id)
        if self._clearing:
            raise StaleBitmapAccess("clear already in progress")
        self._clearing = True
        self._clear_epoch += 1
        self._redirty.clear()
        return self._clear_epoch

    def end_clear(self, job_id: str, cleared: set[int]) -> set[int]:
        """Commit a clear, preserving every concurrent redirty.

        Returns the set of blocks that were actually cleared.
        """
        self._require_owner(job_id)
        if not self._clearing:
            raise StaleBitmapAccess("no clear in progress")
        protected = set(self._redirty)
        # A block redirtied during the window stays dirty even if it was part
        # of the requested clear set.
        actually_cleared = (cleared - protected) & set(self.dirty)
        self.dirty -= actually_cleared
        self._clearing = False
        self._redirty.clear()
        self._mutations += 1
        return actually_cleared

    def finalize(self, job_id: str) -> None:
        self._require_owner(job_id)
        self.state = BitmapState.FINALIZED

    def abandon(self, job_id: str) -> None:
        """Mark a failed job's bitmap unusable; it can never be finalized."""
        if job_id != self.binding.job_id:
            raise StaleBitmapAccess(
                f"only owner {self.binding.job_id!r} can abandon the bitmap"
            )
        self.state = BitmapState.ABANDONED

    def bytes_dirty(self, block_size: int) -> int:
        return len(self.dirty) * block_size


class BitmapRegistry:
    """One active bitmap per disk; stale access is counted and rejected."""

    def __init__(self) -> None:
        self._active: dict[str, Bitmap] = {}
        self._history: list[Bitmap] = []
        self.stale_events = 0

    def bind(
        self,
        bitmap_id: str,
        job_id: str,
        disk_id: str,
        snapshot_generation: int,
        disk_version: DiskVersion,
    ) -> Bitmap:
        existing = self._active.get(disk_id)
        if existing is not None and existing.state is BitmapState.ACTIVE:
            raise StaleBitmapAccess(
                f"disk {disk_id!r} already has an active bitmap "
                f"{existing.bitmap_id!r} bound to job "
                f"{existing.owner_job_id!r}"
            )
        for old in self._history:
            if old.bitmap_id == bitmap_id:
                raise StaleBitmapAccess(
                    f"bitmap id {bitmap_id!r} already used; identities are unique"
                )
        binding = BitmapBinding(
            bitmap_id=bitmap_id,
            job_id=job_id,
            disk_id=disk_id,
            snapshot_generation=snapshot_generation,
            disk_version=disk_version,
        )
        bitmap = Bitmap(binding)
        self._active[disk_id] = bitmap
        self._history.append(bitmap)
        return bitmap

    def active_bitmap(self, disk_id: str) -> Bitmap | None:
        bitmap = self._active.get(disk_id)
        if bitmap is not None and bitmap.state is BitmapState.ACTIVE:
            return bitmap
        return None

    def route_guest_write(self, disk_id: str, block: int) -> bool:
        """Guest write hook: mark the active bitmap, if any.

        Guest writes are not owned by a backup job, so the registry routes
        them to whichever bitmap is currently bound. A finalized/abandoned
        bitmap silently ignores the event (its job is over).
        """
        bitmap = self.active_bitmap(disk_id)
        if bitmap is None:
            return False
        return bitmap.mark_dirty(block, bitmap.owner_job_id)

    def reject_late_access(self, disk_id: str, job_id: str) -> None:
        """Record that a stale job tried to mutate a bitmap it no longer owns."""
        self.stale_events += 1

    def release(self, bitmap: Bitmap) -> None:
        current = self._active.get(bitmap.binding.disk_id)
        if current is bitmap:
            del self._active[bitmap.binding.disk_id]

    def history(self, disk_id: str | None = None) -> list[Bitmap]:
        if disk_id is None:
            return list(self._history)
        return [
            bitmap
            for bitmap in self._history
            if bitmap.binding.disk_id == disk_id
        ]

    def bitmap_bytes(self, block_size: int) -> int:
        # Dirty-set bookkeeping plus per-bitmap metadata, bounded by history.
        return sum(
            (len(bitmap.dirty) + len(bitmap._redirty)) * 8
            for bitmap in self._history
        ) + len(self._history) * 64
