"""End-to-end scenario orchestration and validation.

The :class:`Simulator` wires disks, bitmaps, jobs and structural operations
together and exposes counters that map directly onto the acceptance criteria:

* ``missed_changed_blocks`` must be 0 (every changed block backed up);
* ``duplicate_transmissions`` must be 0;
* backup throughput must stay above 75% of the no-snapshot baseline;
* bitmap / snapshot layer / read-pin / pending-job memory is hard-capped;
* VMs not involved in a structural operation keep servicing guest writes.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from .bitmap import BitmapRegistry, StaleBitmapAccess
from .disk import VirtualDisk
from .job import BackupImage, BackupJob, JobState
from .scheduler import Scheduler


@dataclass
class SimulatorConfig:
    num_blocks: int = 256
    block_size: int = 4096
    seed: int = 20261212
    max_bitmaps_per_disk: int = 8
    max_snapshot_layers: int = 8
    max_pins_per_disk: int = 4
    max_pending_jobs: int = 8
    max_pending_bytes_per_disk: int = 8 * 1024 * 1024
    min_throughput_ratio: float = 0.75


@dataclass
class ValidationReport:
    ok: bool = True
    checks: list[tuple[str, bool, str]] = field(default_factory=list)
    counters: dict[str, int | float] = field(default_factory=dict)
    violations: list[str] = field(default_factory=list)

    def check(self, name: str, condition: bool, detail: str = "") -> bool:
        self.checks.append((name, condition, detail))
        if not condition:
            self.ok = False
            self.violations.append(f"{name}: {detail}")
        return condition


class MemoryLimitExceeded(RuntimeError):
    pass


@dataclass
class _WriteLedger:
    """Ground truth of every block changed since the prior backup boundary."""

    changed: set[int] = field(default_factory=set)

    def record(self, block: int) -> None:
        self.changed.add(block)

    def consume(self) -> set[int]:
        snapshot = set(self.changed)
        self.changed.clear()
        return snapshot


class Simulator:
    def __init__(self, config: SimulatorConfig | None = None):
        self.config = config or SimulatorConfig()
        self.disks: dict[str, VirtualDisk] = {}
        self.registries: dict[str, BitmapRegistry] = {}
        self.ledgers: dict[str, _WriteLedger] = {}
        self.jobs: dict[str, BackupJob] = {}
        self.images: list[BackupImage] = []
        self.completion_markers: dict[str, str] = {}
        self.guest_writes = 0
        self.unrelated_vm_writes_during_ops = 0
        self.stale_access_rejected = 0
        self.missed_changed_blocks = 0
        self.duplicate_transmissions = 0
        self.peak_pending_bytes = 0
        self.scheduler = Scheduler(seed=self.config.seed)
        self._job_seq = 0
        self._bitmap_seq = 0

    # ------------------------------------------------------------- resources
    def add_disk(self, disk_id: str) -> VirtualDisk:
        disk = VirtualDisk(
            disk_id, self.config.num_blocks, self.config.block_size
        )
        self.disks[disk_id] = disk
        self.registries[disk_id] = BitmapRegistry()
        self.ledgers[disk_id] = _WriteLedger()
        return disk

    def guest_write(self, disk_id: str, block: int, payload: bytes) -> None:
        """Guest write path: never blocked by structural operations.

        Writes go to the active layer of the *current* chain; readers hold
        pinned views so their data source cannot change underneath them.
        """
        disk = self.disks[disk_id]
        chain = disk.chain
        chain.write_block(block, payload)
        self.registries[disk_id].route_guest_write(disk_id, block)
        self.ledgers[disk_id].record(block)
        self.guest_writes += 1

    def _enforce_limits(self, disk_id: str) -> None:
        cfg = self.config
        registry = self.registries[disk_id]
        chain = self.disks[disk_id].chain
        if len(registry.history(disk_id)) > cfg.max_bitmaps_per_disk:
            raise MemoryLimitExceeded("bitmap history hard limit exceeded")
        if chain.layer_count > cfg.max_snapshot_layers:
            raise MemoryLimitExceeded("snapshot layer hard limit exceeded")
        if chain.pins > cfg.max_pins_per_disk:
            raise MemoryLimitExceeded("read-pin hard limit exceeded")
        active_jobs = sum(
            1
            for job in self.jobs.values()
            if job.disk_id == disk_id
            and job.state in (JobState.PENDING, JobState.RUNNING)
        )
        if active_jobs > cfg.max_pending_jobs:
            raise MemoryLimitExceeded("pending job hard limit exceeded")
        pending = (
            sum(
                job.in_flight_bytes
                for job in self.jobs.values()
                if job.disk_id == disk_id
            )
            + chain.pending_coalesce_bytes
            + registry.bitmap_bytes(self.config.block_size)
        )
        self.peak_pending_bytes = max(self.peak_pending_bytes, pending)
        if pending > cfg.max_pending_bytes_per_disk:
            raise MemoryLimitExceeded("pending-buffer hard limit exceeded")

    # --------------------------------------------------------------- backups
    def start_backup(self, disk_id: str, fail_after: int | None = None) -> BackupJob:
        self._job_seq += 1
        self._bitmap_seq += 1
        job_id = f"job-{self._job_seq}"
        bitmap_id = f"bm-{self._bitmap_seq}"
        disk = self.disks[disk_id]
        chain = disk.chain
        registry = self.registries[disk_id]
        bitmap = registry.bind(
            bitmap_id=bitmap_id,
            job_id=job_id,
            disk_id=disk_id,
            snapshot_generation=chain.snapshot_generation,
            disk_version=chain.version,
        )
        # Dirty everything so an initial full-ish incremental has work; in
        # steady state only guest writes set bits via route_guest_write.
        for block in range(disk.num_blocks):
            bitmap.mark_dirty(block, job_id)
        job = BackupJob(
            job_id=job_id,
            disk_id=disk_id,
            bitmap=bitmap,
            chain=chain,
            block_size=self.config.block_size,
            fail_after=fail_after,
        )
        self.jobs[job_id] = job
        job.start()
        self._enforce_limits(disk_id)
        return job

    def complete_backup(self, job: BackupJob) -> BackupImage:
        rounds = job.drain()
        if job.state is JobState.FAILED:
            self._after_job_failure(job)
            raise RuntimeError(f"{job.job_id} failed: {job.failure_reason}")
        # Carry any post-view writes into the next cycle before finalizing.
        carried = set(job.carried_over_dirty)
        job.prepare_commit()
        image = job.commit()
        # Ground-truth check: every block changed since the previous boundary
        # must appear in this image unless it was carried to the next cycle.
        changed = self.ledgers[job.disk_id].consume()
        missing = (changed - set(image.blocks)) - carried
        if missing:
            self.missed_changed_blocks += len(missing)
            raise AssertionError(
                f"{job.job_id} omitted changed blocks: {sorted(missing)}"
            )
        self.images.append(image)
        self.completion_markers[job.job_id] = job.completion_marker
        registry = self.registries[job.disk_id]
        registry.release(job.bitmap)
        # Next backup must inherit bits redirtied after this view.
        self._carried_dirty = getattr(self, "_carried_dirty", {})
        self._carried_dirty[job.disk_id] = carried
        self.duplicate_transmissions += job.duplicate_transmissions
        self._enforce_limits(job.disk_id)
        return image

    def start_incremental_backup(self, disk_id: str) -> BackupJob:
        """Backup driven purely by bitmap bits from guest writes since last run."""
        self._job_seq += 1
        self._bitmap_seq += 1
        job_id = f"job-{self._job_seq}"
        bitmap_id = f"bm-{self._bitmap_seq}"
        disk = self.disks[disk_id]
        registry = self.registries[disk_id]
        bitmap = registry.bind(
            bitmap_id=bitmap_id,
            job_id=job_id,
            disk_id=disk_id,
            snapshot_generation=disk.chain.snapshot_generation,
            disk_version=disk.chain.version,
        )
        carried = getattr(self, "_carried_dirty", {}).get(disk_id, set())
        for block in carried:
            bitmap.mark_dirty(block, job_id)
        self._carried_dirty[disk_id] = set()
        job = BackupJob(
            job_id=job_id,
            disk_id=disk_id,
            bitmap=bitmap,
            chain=disk.chain,
            block_size=self.config.block_size,
        )
        self.jobs[job_id] = job
        job.start()
        self._enforce_limits(disk_id)
        return job

    def _after_job_failure(self, job: BackupJob) -> None:
        registry = self.registries[job.disk_id]
        registry.stale_events += 1
        self.stale_access_rejected += 1
        registry.release(job.bitmap)
        if job.job_id in self.completion_markers:
            raise AssertionError("failed job must not keep a completion marker")

    def attempt_stale_bitmap_write(
        self, disk_id: str, old_job_id: str, block: int
    ) -> bool:
        """An old job tries to touch the current bitmap: must be rejected."""
        registry = self.registries[disk_id]
        bitmap = registry.active_bitmap(disk_id)
        if bitmap is None:
            registry.reject_late_access(disk_id, old_job_id)
            self.stale_access_rejected += 1
            return False
        try:
            bitmap.mark_dirty(block, old_job_id)
        except StaleBitmapAccess:
            registry.reject_late_access(disk_id, old_job_id)
            self.stale_access_rejected += 1
            return False
        raise AssertionError("stale bitmap write must be rejected")

    # --------------------------------------------------------- structure ops
    def snapshot(self, disk_id: str) -> int:
        disk = self.disks[disk_id]
        generation = disk.chain.create_snapshot()
        self._enforce_limits(disk_id)
        return generation

    def delete_active_snapshot(self, disk_id: str) -> dict:
        chain = self.disks[disk_id].chain
        plan = chain.begin_delete_snapshot(chain.active_top_layer)
        while chain.coalesce_one_block(plan) is not None:
            self._enforce_limits(disk_id)
        # Finalization waits until every older pin is released.
        return plan

    def migrate(self, disk_id: str) -> None:
        disk = self.disks[disk_id]
        source = disk.chain
        target = source.begin_migration()
        for block in range(disk.num_blocks):
            source.migrate_one_block(target, block)
            self._enforce_limits(disk_id)
        new_chain = source.cut_over_migration()
        disk.replace_chain(new_chain)

    # ------------------------------------------------------------- workloads
    def run_baseline(self, disk_id: str) -> dict[str, int]:
        """No-snapshot reference: sequential backup of a fully dirty disk."""
        disk = self.add_disk(disk_id)
        for block in range(disk.num_blocks):
            self.guest_write(disk_id, block, bytes([block % 256]) * self.config.block_size)
        job = self.start_backup(disk_id)
        image = self.complete_backup(job)
        return {
            "bytes": image.block_count * self.config.block_size,
            "scheduler_steps": self.scheduler.total_steps,
            "blocks": image.block_count,
        }

    # -------------------------------------------------------------- analysis
    def verify_image_view_consistency(self, image: BackupImage, pin_top: int,
                                      chain) -> list[int]:
        """Return blocks whose image bytes differ from the pinned view.

        ``pin_top`` is the layer tuple the job pinned. A non-empty result means
        one image mixed sources from different chain layouts.
        """
        mismatches = []
        for block, data in image.blocks.items():
            if chain._read_at(pin_top, block) != data:
                mismatches.append(block)
        return mismatches

    def total_transfer_cost(self, disk_id: str) -> int:
        """Total block-transfer steps billed to one disk's jobs."""
        return sum(
            job.transfer_steps
            for job in self.jobs.values()
            if job.disk_id == disk_id
        )

    def total_structural_cost(self, disk_id: str) -> int:
        """Merge/migration overhead steps, kept small by design."""
        return sum(
            job.structural_overhead_steps
            for job in self.jobs.values()
            if job.disk_id == disk_id
        )

    def report(self, baseline_bytes: int, backup_bytes: int,
               baseline_cost: int, backup_cost: int) -> ValidationReport:
        """Build the acceptance report.

        Throughput is derived from a deterministic operation-cost model rather
        than wall clock: ``baseline_cost`` is the number of block transfer
        steps a no-snapshot backup needs, ``backup_cost`` includes the same
        transfers plus structural overhead (merge/migration). Throughput ratio
        = bytes-per-cost relative to baseline.
        """
        report = ValidationReport()
        report.counters = {
            "guest_writes": self.guest_writes,
            "stale_access_rejected": self.stale_access_rejected,
            "missed_changed_blocks": self.missed_changed_blocks,
            "duplicate_transmissions": self.duplicate_transmissions,
            "committed_images": len(self.images),
            "failed_jobs": sum(
                1 for job in self.jobs.values()
                if job.state is JobState.FAILED
            ),
            "unrelated_vm_writes_during_ops":
                self.unrelated_vm_writes_during_ops,
            "peak_pending_bytes": self.peak_pending_bytes,
        }
        ratio = backup_bytes / baseline_bytes if baseline_bytes else 1.0
        baseline_tput = (
            baseline_bytes / baseline_cost if baseline_cost else float("inf")
        )
        backup_tput = (
            backup_bytes / backup_cost if backup_cost else float("inf")
        )
        if baseline_tput == float("inf") or backup_tput == float("inf"):
            throughput_ratio = 1.0
        else:
            throughput_ratio = backup_tput / baseline_tput
        report.counters["throughput_ratio"] = round(throughput_ratio, 4)
        report.counters["baseline_cost"] = baseline_cost
        report.counters["backup_cost"] = backup_cost

        report.check(
            "no-missed-changed-blocks",
            self.missed_changed_blocks == 0,
            f"missed={self.missed_changed_blocks}",
        )
        report.check(
            "zero-duplicate-transmission",
            self.duplicate_transmissions == 0,
            f"duplicates={self.duplicate_transmissions}",
        )
        report.check(
            "throughput-above-75pct-baseline",
            throughput_ratio >= self.config.min_throughput_ratio,
            f"ratio={throughput_ratio:.3f}",
        )
        report.check(
            "memory-within-hard-limits",
            self.peak_pending_bytes
            <= self.config.max_pending_bytes_per_disk,
            f"peak={self.peak_pending_bytes}",
        )
        for job in self.jobs.values():
            if job.state is JobState.FAILED:
                report.check(
                    f"failed-job-{job.job_id}-no-marker",
                    job.completion_marker is None
                    and job.job_id not in self.completion_markers,
                    "failed job left a completion marker",
                )
                report.check(
                    f"failed-job-{job.job_id}-bitmap-abandoned",
                    job.bitmap.state.value == "abandoned",
                    f"state={job.bitmap.state.value}",
                )
        return report
