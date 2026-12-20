"""what a stream's checkpoint folder says about its batches, read without spark.

spark writes offsets/N when it plans batch N, and commits/N once the batch has finished, so
the two folders tell a planned batch from a finished one. the job's start-up guard and the
drill both read them, and a topic stream records each batch's planned end in the database
(adr 06). nothing here ever writes to a checkpoint.
"""

from __future__ import annotations

import json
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


def planned_offsets(checkpoint_path: Path, batch_id: int) -> list[tuple[str, int, int]]:
    """where a topic batch ends: the next offset to read in every partition it covers.

    spark writes offsets/N before it runs batch N and reads the same file again when it
    replays the batch after a crash, so every attempt sees the same numbers. the file's
    last line is the topic source's position, in the json kafka's startingOffsets reads,
    such as {"shopper-events":{"0":4313,"1":4184,"2":4124}}.

    Returns:
        one (topic, partition, next offset) per partition, sorted.

    Raises:
        ValueError: the batch's plan holds no topic position, as for a folder stream.
    """
    lines = (checkpoint_path / "offsets" / str(batch_id)).read_text(encoding="utf-8").splitlines()
    position = json.loads(lines[-1]) if lines else None
    if not isinstance(position, dict) or not all(
        isinstance(partitions, dict) for partitions in position.values()
    ):
        msg = f"offsets/{batch_id} in {checkpoint_path} holds no topic position"
        raise ValueError(msg)
    return sorted(
        (str(topic), int(partition), int(offset))
        for topic, partitions in position.items()
        for partition, offset in partitions.items()
    )
