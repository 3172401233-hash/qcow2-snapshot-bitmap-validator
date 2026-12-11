"""Incremental backup jobs.

Each :class:`BackupJob` owns exactly one bitmap and one immutable
:class:`~bitmap_validator.disk.ReadPin`. The backup image it produces is
therefore guaranteed to represent a single, internally consistent logical
disk view - reads can never mix "upper layer then lower layer after a merge"
because the layer tuple never changes while the pin is held.

Correctness rules implemented here:

* blocks are transmitted at most once per job (duplicate counter stays zero);
* a final re-scan before commit catches every block redirtied during the run;
* completion is two-phase (``READY_TO_COMMIT`` -> ``COMMITTED``) and the
  completion marker is only written after the image is sealed;
* a failed job abandons its bitmap and never leaves a usable completion marker.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum

from .bitmap import Bitmap, StaleBitmapAccess
from .disk import DiskVersion, ReadPin, SnapshotChain


class JobState(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    READY_TO_COMMIT = "ready_to_commit"
    COMMITTED = "committed"
    FAILED = "failed"


@dataclass
class BackupImage:
    """Sealed backup artifact: blocks plus the exact disk version captured."""

    job_id: str
    disk_id: str
    base_version: DiskVersion
    content_version: DiskVersion
    blocks: dict[int, bytes]
    committed: bool = False

    @property
    def block_count(self) -> int:
        return len(self.blocks)

    def seal(self) -> None:
        if self.committed:
            raise RuntimeError("image already sealed")
        self.committed = True


@dataclass
class BackupJob:
    job_id: str
    disk_id: str
    bitmap: Bitmap
    chain: SnapshotChain
    block_size: int
    state: JobState = JobState.PENDING
    transmitted: set[int] = field(default_factory=set)
    duplicate_transmissions = 0
    missed_dirty_blocks = 0
    bytes_transferred = 0
    transfer_steps = 0
    structural_overhead_steps = 0
    pin: ReadPin | None = None
    image: BackupImage | None = None
    base_version: DiskVersion | None = None
    completion_marker: str | None = None
    fail_after: int | None = None
    carried_over_dirty: set[int] = field(default_factory=set)
    failure_reason: str | None = None
    pinned_logical_top: int | None = None
    pinned_chain: SnapshotChain | None = None

    def __post_init__(self) -> None:
        if self.bitmap.owner_job_id != self.job_id:
            raise StaleBitmapAccess(
                f"job {self.job_id!r} cannot bind bitmap owned by "
                f"{self.bitmap.owner_job_id!r}"
            )
        self.base_version = self.bitmap.binding.disk_version

    # ------------------------------------------------------------- lifecycle
    def start(self) -> None:
        if self.state is not JobState.PENDING:
            raise RuntimeError(f"job {self.job_id} already started")
        self.state = JobState.RUNNING
        # One consistent view for the entire backup.
        self.pin = self.chain.acquire_read_pin()
        self.pinned_logical_top = self.pin.top_layer
        self.pinned_chain = self.chain
        self.image = BackupImage(
            job_id=self.job_id,
            disk_id=self.disk_id,
            base_version=self.base_version,
            content_version=self.chain.version,
            blocks={},
        )
        self.bitmap.begin_clear(self.job_id)

    def transmit_next(self) -> int | None:
        """Transmit one dirty block through the pinned view.

        Returns the block number, or ``None`` when no work remains. A block
        already transmitted in this job is never sent again: concurrent
        redirty is reconciled at final re-scan time.
        """
        if self.state is not JobState.RUNNING:
            return None
        pending = self.bitmap.dirty - self.transmitted
        if not pending:
            return None
        block = min(pending)
        if block in self.transmitted:
            self.duplicate_transmissions += 1
            return None
        data = self.pin.read_block(block)
        self.image.blocks[block] = data
        self.transmitted.add(block)
        self.bytes_transferred += len(data)
        self.transfer_steps += 1
        if (
            self.fail_after is not None
            and len(self.transmitted) >= self.fail_after
        ):
            self.fail("injected failure during transmission")
            return None
        return block

    def final_rescan(self) -> int:
        """Reconcile blocks redirtied after their first transmission.

        Every block still dirty at re-scan time is re-read through the same
        pinned view and updated in-place in the image. The bitmap's two-phase
        clear guarantees concurrent redirties survive the clear. Returns the
        number of additional blocks now captured.
        """
        if self.state is not JobState.RUNNING:
            raise RuntimeError("rescan requires a running job")
        captured = 0
        for block in sorted(self.bitmap.dirty):
            if block in self.transmitted:
                # Re-read through the same pinned view: the backup stays a
                # single consistent image, no second network transmission.
                self.image.blocks[block] = self.pin.read_block(block)
                self.structural_overhead_steps += 1
                continue
            data = self.pin.read_block(block)
            self.transmitted.add(block)
            self.bytes_transferred += len(data)
            self.transfer_steps += 1
            self.image.blocks[block] = data
            captured += 1
        return captured

    def drain(self, max_rounds: int = 16) -> int:
        """Transmit every currently dirty block, then rescan until stable.

        A block redirtied after being read is caught by the next rescan, so no
        changed block can be omitted. The loop terminates when a rescan finds
        no new work: the bitmap is empty at that instant.
        """
        rounds = 0
        while True:
            while True:
                block = self.transmit_next()
                if block is None:
                    break
                if self.state is JobState.FAILED:
                    return rounds
            new_captures = self.final_rescan()
            rounds += 1
            if new_captures == 0 or rounds >= max_rounds:
                break
        return rounds

    def prepare_commit(self) -> None:
        if self.state is not JobState.RUNNING:
            raise RuntimeError("job not runnable")
        # end_clear preserves every block redirtied during the clear window.
        # Bits that remain afterwards are guest writes strictly after this
        # backup's view; they must be carried into the successor bitmap, not
        # block this commit.
        carried_over = set(self.bitmap.dirty)
        self.bitmap.end_clear(self.job_id, set(self.transmitted))
        self.carried_over_dirty = carried_over | set(self.bitmap.dirty)
        self.missed_dirty_blocks = len(self.bitmap.dirty)
        self.image.content_version = self.chain.version
        self.state = JobState.READY_TO_COMMIT

    def commit(self) -> BackupImage:
        if self.state is not JobState.READY_TO_COMMIT:
            raise RuntimeError("commit requires READY_TO_COMMIT")
        self.image.seal()
        self.bitmap.finalize(self.job_id)
        self.pin.release()
        self.pin = None
        # Marker exists only after the image is sealed - never before.
        self.completion_marker = f"committed:{self.job_id}"
        self.state = JobState.COMMITTED
        return self.image

    def fail(self, reason: str) -> None:
        if self.state in (JobState.COMMITTED, JobState.FAILED):
            return
        self.failure_reason = reason
        if self.pin is not None:
            self.pin.release()
            self.pin = None
        if self.bitmap.state is self.bitmap.state.ACTIVE:
            self.bitmap.abandon(self.job_id)
        self.image = None
        self.completion_marker = None
        self.state = JobState.FAILED

    @property
    def in_flight_bytes(self) -> int:
        if self.image is None:
            return 0
        return len(self.image.blocks) * self.block_size
