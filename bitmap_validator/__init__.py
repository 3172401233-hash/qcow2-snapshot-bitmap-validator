"""Concurrent dirty-bitmap / snapshot-chain consistency validator.

The package simulates a qcow2-like virtual disk stack:

* :mod:`bitmap_validator.disk`      - snapshot chain, block contents, merge and
  live block migration with immutable read generations;
* :mod:`bitmap_validator.bitmap`    - dirty bitmaps bound to one
  (job, snapshot-generation, disk-version) tuple;
* :mod:`bitmap_validator.job`       - incremental backup jobs with two-phase
  commit and stale-write rejection;
* :mod:`bitmap_validator.scheduler` - deterministic, single-threaded interleaving
  of guest writes, backups, merges and migrations;
* :mod:`bitmap_validator.simulator` - scenario driver and hard-limit accounting.
"""

from .bitmap import Bitmap, BitmapRegistry
from .disk import DiskVersion, SnapshotChain, VirtualDisk
from .job import BackupJob, JobState
from .scheduler import Scheduler
from .simulator import Simulator, SimulatorConfig, ValidationReport

__all__ = [
    "Bitmap",
    "BitmapRegistry",
    "DiskVersion",
    "SnapshotChain",
    "VirtualDisk",
    "BackupJob",
    "JobState",
    "Scheduler",
    "Simulator",
    "SimulatorConfig",
    "ValidationReport",
]
