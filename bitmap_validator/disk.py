"""qcow2-like snapshot chain with immutable read generations.

The chain is a stack of copy-on-write layers. Layer 0 is the backing file;
the highest layer is the active (writable) layer. A guest write allocates a
new block in the active layer and bumps the disk version.

Structural operations (snapshot deletion / block coalescing and live block
migration) never mutate the view of an in-flight reader:

* every reader acquires a :class:`ReadPin` describing one immutable
  ``(chain, top_layer)`` tuple;
* coalescing copies blocks downward but keeps every pinned layer alive and
  only advances the structural top once no pin still needs the old layout;
* migration builds a full destination chain and performs one atomic cut-over;
  pins taken before the cut-over keep reading the source chain.

This is the mechanism that makes "half of a block read from the upper layer
and half from the lower layer after a merge" impossible: the layer tuple used
by a single read is fixed before the first byte is transferred.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional


class StructuralBusyError(RuntimeError):
    """Raised when a structural change is attempted while it is unsafe."""


@dataclass(frozen=True)
class DiskVersion:
    """Monotonic identity of the logical disk content.

    ``counter`` increments on every guest write. Two disk versions are equal
    only if the whole logical disk content is guaranteed identical.
    """

    counter: int

    def next(self) -> "DiskVersion":
        return DiskVersion(self.counter + 1)


@dataclass
class _Layer:
    layer_id: int
    blocks: dict[int, bytes] = field(default_factory=dict)


class ReadPin:
    """Fixed read view: ``(chain, top_layer)`` captured at acquisition."""

    __slots__ = ("chain", "top_layer", "generation", "released")

    def __init__(self, chain: "SnapshotChain", top_layer: int, generation: int):
        self.chain = chain
        self.top_layer = top_layer
        self.generation = generation
        self.released = False

    def read_block(self, block: int) -> bytes:
        if self.released:
            raise RuntimeError("read pin released before backup completed")
        return self.chain._read_at(self.top_layer, block)

    def release(self) -> None:
        if not self.released:
            self.released = True
            self.chain._release_pin(self)

    def __enter__(self) -> "ReadPin":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.release()


class SnapshotChain:
    """A single virtual disk backed by a stack of CoW layers."""

    def __init__(self, disk_id: str, num_blocks: int, block_size: int = 4096):
        self.disk_id = disk_id
        self.num_blocks = num_blocks
        self.block_size = block_size
        self._layers: list[_Layer] = [_Layer(0)]
        self._active_top = 0
        self._next_layer_id = 1
        self._version = DiskVersion(0)
        self._read_generation = 0
        self._pins: set[ReadPin] = set()
        self._snapshot_generation = 0
        # Logical layer index -> physical layer index. Structural finalize
        # rewrites this map so old pins keep reading identical content.
        self._logical_to_physical: list[int] = [0]
        # Pending coalesce work: list of (top_layer_to_remove, copied blocks).
        self._pending_coalesce: list[dict] = []
        # Destination chain while a live migration is in progress.
        self._migration_target: Optional["SnapshotChain"] = None
        self.migration_cut_over = False

    # ------------------------------------------------------------------ state
    @property
    def version(self) -> DiskVersion:
        return self._version

    @property
    def snapshot_generation(self) -> int:
        """Structural generation; bumps on create/delete/migration cut-over."""
        return self._snapshot_generation

    @property
    def layer_count(self) -> int:
        return len(self._layers)

    @property
    def active_top_layer(self) -> int:
        return self._active_top

    @property
    def pins(self) -> int:
        return len(self._pins)

    @property
    def pending_coalesce_bytes(self) -> int:
        return sum(
            len(plan["remaining"]) * self.block_size
            for plan in self._pending_coalesce
        )

    @property
    def has_pending_coalesce(self) -> bool:
        return bool(self._pending_coalesce)

    # ------------------------------------------------------------- guest I/O
    def write_block(self, block: int, data: bytes) -> DiskVersion:
        """Guest write into the active layer; never touches pinned views."""
        if not 0 <= block < self.num_blocks:
            raise IndexError(block)
        if len(data) > self.block_size:
            raise ValueError("block payload exceeds block size")
        self._layers[self._active_top].blocks[block] = data
        self._version = self._version.next()
        return self._version

    def _read_at(self, logical_top: int, block: int) -> bytes:
        physical_top = self._logical_to_physical[logical_top]
        for physical_idx in range(physical_top, -1, -1):
            block_map = self._layers[physical_idx].blocks
            if block in block_map:
                return block_map[block]
        return b"\x00" * self.block_size

    def read_latest(self, block: int) -> bytes:
        return self._read_at(self._active_top, block)

    # ------------------------------------------------------------- snapshots
    def create_snapshot(self) -> int:
        """Freeze the current active layer and append a new writable layer."""
        new_layer = _Layer(self._next_layer_id)
        self._next_layer_id += 1
        self._layers.append(new_layer)
        self._active_top = len(self._layers) - 1
        self._logical_to_physical.append(self._active_top)
        self._snapshot_generation += 1
        return self._snapshot_generation

    def acquire_read_pin(self) -> ReadPin:
        """Capture an immutable read view of the *current* logical disk."""
        self._read_generation += 1
        pin = ReadPin(self, self._active_top, self._read_generation)
        self._pins.add(pin)
        return pin

    def _release_pin(self, pin: ReadPin) -> None:
        self._pins.discard(pin)
        self._try_finalize_coalesce()

    # --------------------------------------------------------------- coalesce
    def begin_delete_snapshot(self, layer_to_remove: int) -> dict:
        """Begin merging ``layer_to_remove`` into its direct child.

        The top of the merged pair must be the active top: qcow2 internal
        snapshots are deleted from the active end. The structural top is kept
        alive for existing pins; it is removed only after every pin captured
        before the merge has been released.
        """
        if self._pins:
            raise StructuralBusyError(
                "cannot delete a snapshot while a backup holds a read pin; "
                "the delete must block until the backup view is released"
            )
        if layer_to_remove != self._active_top or layer_to_remove == 0:
            raise StructuralBusyError(
                f"only the active top layer can be coalesced, got "
                f"{layer_to_remove} with top {self._active_top}"
            )
        if self._migration_target is not None:
            raise StructuralBusyError("migration in progress")
        plan = {
            "layer_to_remove": layer_to_remove,
            "child": layer_to_remove - 1,
            "remaining": set(self._layers[layer_to_remove].blocks),
            "pinned_top": layer_to_remove,
            "done": False,
        }
        self._pending_coalesce.append(plan)
        return plan

    def coalesce_one_block(self, plan: dict) -> Optional[int]:
        """Copy one block from the doomed layer into its child.

        Returns the coalesced block number, or ``None`` when complete.
        Copies go downward and never overwrite a child block that already
        holds a newer allocation, mirroring qcow2 merge semantics.
        """
        if plan["done"]:
            return None
        if not plan["remaining"]:
            plan["done"] = True
            self._try_finalize_coalesce()
            return None
        block = plan["remaining"].pop()
        upper = self._layers[plan["layer_to_remove"]]
        child = self._layers[plan["child"]]
        # Only the active (newest) top can be coalesced, so its allocation
        # always wins over the older child allocation.
        child.blocks[block] = upper.blocks[block]
        return block

    def _try_finalize_coalesce(self) -> None:
        for plan in self._pending_coalesce:
            if not plan["done"]:
                continue
            blocked = any(
                pin.top_layer >= plan["pinned_top"] for pin in self._pins
            )
            if blocked:
                # Keep the doomed physical layer (and its blocks) alive for
                # existing pins; do not mark finalized yet.
                continue
            removed = plan["layer_to_remove"]
            child = plan["child"]
            # The child now holds merged content; redirect logical indices so
            # pins created before the merge resolve to the same logical bytes.
            for logical, physical in enumerate(self._logical_to_physical):
                if physical >= removed:
                    self._logical_to_physical[logical] = physical - 1
            self._layers.pop(removed)
            self._active_top = child
            self._snapshot_generation += 1
            plan["finalized"] = True
            plan["new_logical_top"] = self._logical_to_physical[
                plan["pinned_top"]
            ]
        self._pending_coalesce = [
            plan for plan in self._pending_coalesce if not plan.get("finalized")
        ]

    # -------------------------------------------------------------- migration
    def begin_migration(self) -> "SnapshotChain":
        if self._migration_target is not None:
            raise StructuralBusyError("migration already in progress")
        target = SnapshotChain(self.disk_id, self.num_blocks, self.block_size)
        target._layers = [
            _Layer(layer.layer_id, dict(layer.blocks)) for layer in self._layers
        ]
        target._active_top = self._active_top
        target._next_layer_id = self._next_layer_id
        target._version = self._version
        target._snapshot_generation = self._snapshot_generation
        target._logical_to_physical = list(self._logical_to_physical)
        self._migration_target = target
        return target

    def migrate_one_block(self, target: "SnapshotChain", block: int) -> None:
        """Re-sync one block to the destination after post-start guest writes."""
        if self._migration_target is not target:
            raise StructuralBusyError("unknown migration target")
        for layer_idx in range(self._active_top, -1, -1):
            if block in self._layers[layer_idx].blocks:
                target._layers[target._active_top].blocks[block] = (
                    self._layers[layer_idx].blocks[block]
                )
                return
        target._layers[target._active_top].blocks.pop(block, None)

    def cut_over_migration(self) -> "SnapshotChain":
        """Atomic switch to the destination; old pins keep the source view."""
        target = self._migration_target
        if target is None:
            raise StructuralBusyError("no migration in progress")
        target._version = self._version
        self._migration_target = None
        self.migration_cut_over = True
        self._snapshot_generation += 1
        target._snapshot_generation = self._snapshot_generation
        return target

    # ------------------------------------------------------------ inspection
    def logical_equals(self, other: "SnapshotChain") -> bool:
        if self.num_blocks != other.num_blocks:
            return False
        return all(
            self.read_latest(block) == other.read_latest(block)
            for block in range(self.num_blocks)
        )

    def allocated_blocks(self) -> int:
        return sum(len(layer.blocks) for layer in self._layers)


class VirtualDisk:
    """Facade combining a chain with stable identity metadata."""

    def __init__(self, disk_id: str, num_blocks: int, block_size: int = 4096):
        self.disk_id = disk_id
        self.num_blocks = num_blocks
        self.block_size = block_size
        self.chain = SnapshotChain(disk_id, num_blocks, block_size)

    def replace_chain(self, chain: SnapshotChain) -> None:
        if chain.disk_id != self.disk_id:
            raise ValueError("disk id mismatch during chain replacement")
        self.chain = chain

    @property
    def version(self) -> DiskVersion:
        return self.chain.version

    @property
    def snapshot_generation(self) -> int:
        return self.chain.snapshot_generation
