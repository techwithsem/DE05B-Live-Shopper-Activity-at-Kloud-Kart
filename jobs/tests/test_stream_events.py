"""tests for the streaming job's start-up guard; they run in the container."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from kloudkart.settings import load_settings
from kloudkart.sink import write_batch
from stream_events import refuse_stale_checkpoint
from tests.stage_rows import STREAM, stage_row

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = [pytest.mark.container, pytest.mark.usefixtures("test_schema")]


@pytest.fixture(name="checkpoints")
def fixture_checkpoints(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """an empty checkpoint folder for the test stream."""
    monkeypatch.setenv("CHECKPOINT_DIR", str(tmp_path))
    monkeypatch.setenv("STREAM_NAME", STREAM)
    return tmp_path / STREAM


def test_a_brand_new_stream_may_start(checkpoints: Path) -> None:
    """no checkpoint and no history: a normal first start."""
    assert not checkpoints.exists()
    refuse_stale_checkpoint(load_settings())


def plan(checkpoints: Path, *batch_ids: int) -> None:
    """write offset files, as spark does when it plans a batch."""
    offsets = checkpoints / "offsets"
    offsets.mkdir(parents=True, exist_ok=True)
    for batch_id in batch_ids:
        (offsets / str(batch_id)).write_text("v1\n", encoding="utf-8")


def test_a_stream_with_its_checkpoint_may_start(checkpoints: Path) -> None:
    """claims and plans agree: a normal restart."""
    write_batch([stage_row()], 0, STREAM)
    plan(checkpoints, 0)
    refuse_stale_checkpoint(load_settings())


def test_a_batch_planned_but_not_claimed_may_start(checkpoints: Path) -> None:
    """a crash before the claim: spark runs the planned batch again, which is the point."""
    write_batch([stage_row()], 0, STREAM)
    plan(checkpoints, 0, 1)
    refuse_stale_checkpoint(load_settings())


@pytest.mark.usefixtures("checkpoints")
def test_a_lost_checkpoint_stops_the_job() -> None:
    """history in the database but no checkpoint: new batches would be skipped, so stop."""
    write_batch([stage_row()], 0, STREAM)
    with pytest.raises(RuntimeError, match="only reaches batch -1"):
        refuse_stale_checkpoint(load_settings())


def test_an_old_copy_of_the_checkpoint_stops_the_job(checkpoints: Path) -> None:
    """a checkpoint restored from an old copy is behind the claims, so stop."""
    write_batch([stage_row()], 0, STREAM)
    write_batch([stage_row(file_name="events_000002_x.csv", row_hash="h-2")], 1, STREAM)
    plan(checkpoints, 0)
    with pytest.raises(RuntimeError, match="claimed batch 1"):
        refuse_stale_checkpoint(load_settings())
