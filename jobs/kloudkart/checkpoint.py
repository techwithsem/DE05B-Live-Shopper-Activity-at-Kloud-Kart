"""what a stream's checkpoint folder says about its batches, read without spark.

spark writes offsets/N when it plans batch N, and commits/N once the batch has finished, so
the two folders tell a planned batch from a finished one. the job's start-up guard and the
drill both read them; nothing here ever writes to a checkpoint.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pathlib import Path


def _last_batch(folder: Path) -> int:
    """the highest batch number with a file in the folder, or -1 when there is none."""
    numbers = [int(path.name) for path in folder.glob("[0-9]*") if path.name.isdigit()]
    return max(numbers, default=-1)


def last_planned_batch(checkpoint_path: Path) -> int:
    """the highest batch number the checkpoint has planned, or -1 when it has none."""
    return _last_batch(checkpoint_path / "offsets")


def last_finished_batch(checkpoint_path: Path) -> int:
    """the highest batch number the checkpoint has finished, or -1 when it has none."""
    return _last_batch(checkpoint_path / "commits")
