"""Checkpoint files for tests, written the way Spark writes them."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pathlib import Path

# The second line of an offsets file: Spark's batch metadata, which the job never reads
METADATA = '{"batchWatermarkMs":0,"batchTimestampMs":1766253600000,"conf":{}}'


def write_plan(checkpoint: Path, batch_id: int, position: str) -> None:
    """Write offsets/<batch_id> as Spark plans a batch: version, metadata, then the position."""
    folder = checkpoint / "offsets"
    folder.mkdir(parents=True, exist_ok=True)
    (folder / str(batch_id)).write_text(f"v1\n{METADATA}\n{position}", encoding="utf-8")
