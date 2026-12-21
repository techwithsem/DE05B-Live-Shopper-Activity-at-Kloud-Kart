"""Tests for the streaming job: its start-up guard, its stop file and a whole run.

They run in the container, where Spark and PostgreSQL are.
"""

from __future__ import annotations

import threading
import time
from typing import TYPE_CHECKING
from unittest.mock import MagicMock

import pytest

import stream_events
from kloudkart.checkpoint import last_finished_batch
from kloudkart.db import connect
from kloudkart.settings import load_settings
from kloudkart.sink import write_batch
from stream_events import refuse_stale_checkpoint, run_until_stopped
from tests.feed_files import write_feed_file
from tests.stage_rows import STREAM, stage_row

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = [pytest.mark.container, pytest.mark.usefixtures("test_schema")]

FILES_RECORDED = "SELECT count(*) FROM processed_files WHERE stream_name = %(stream)s"
EVENTS_WRITTEN = "SELECT count(*) FROM events WHERE stream_name = %(stream)s"


@pytest.fixture(name="checkpoints")
def fixture_checkpoints(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """An empty checkpoint folder for the test stream."""
    monkeypatch.setenv("CHECKPOINT_DIR", str(tmp_path))
    monkeypatch.setenv("STREAM_NAME", STREAM)
    return tmp_path / STREAM


def test_a_brand_new_stream_may_start(checkpoints: Path) -> None:
    """No checkpoint and no history: a normal first start."""
    assert not checkpoints.exists()
    refuse_stale_checkpoint(load_settings())


def plan(checkpoints: Path, *batch_ids: int) -> None:
    """Write offset files, as Spark does when it plans a batch."""
    offsets = checkpoints / "offsets"
    offsets.mkdir(parents=True, exist_ok=True)
    for batch_id in batch_ids:
        (offsets / str(batch_id)).write_text("v1\n", encoding="utf-8")


def test_a_stream_with_its_checkpoint_may_start(checkpoints: Path) -> None:
    """Claims and plans agree: a normal restart."""
    write_batch([stage_row()], 0, STREAM)
    plan(checkpoints, 0)
    refuse_stale_checkpoint(load_settings())


def test_a_batch_planned_but_not_claimed_may_start(checkpoints: Path) -> None:
    """A crash before the claim: Spark runs the planned batch again, which is the point."""
    write_batch([stage_row()], 0, STREAM)
    plan(checkpoints, 0, 1)
    refuse_stale_checkpoint(load_settings())


@pytest.mark.usefixtures("checkpoints")
def test_a_lost_checkpoint_stops_the_job() -> None:
    """History in the database but no checkpoint: new batches would be skipped, so stop."""
    write_batch([stage_row()], 0, STREAM)
    with pytest.raises(RuntimeError, match="only reaches batch -1"):
        refuse_stale_checkpoint(load_settings())


def test_an_old_copy_of_the_checkpoint_stops_the_job(checkpoints: Path) -> None:
    """A checkpoint restored from an old copy is behind the claims, so stop."""
    write_batch([stage_row()], 0, STREAM)
    write_batch([stage_row(file_name="events_000002_x.csv", row_hash="h-2")], 1, STREAM)
    plan(checkpoints, 0)
    with pytest.raises(RuntimeError, match="claimed batch 1"):
        refuse_stale_checkpoint(load_settings())


def test_the_stop_file_waits_for_the_running_batch(tmp_path: Path) -> None:
    """With a batch running the stop waits; between two batches it stops and tidies up."""
    stop_file = tmp_path / f"{STREAM}.stop"
    stop_file.touch()
    status = {"isTriggerActive": True}
    waits: list[int] = []

    def wait(seconds: int) -> bool:
        """One wait on the query; the running batch ends during the first."""
        waits.append(seconds)
        status["isTriggerActive"] = len(waits) < 2
        return False

    query = MagicMock(status=status)
    query.awaitTermination.side_effect = wait
    run_until_stopped(query, stop_file)
    assert waits == [1, 1]
    query.stop.assert_called_once_with()
    assert not stop_file.exists()


def test_a_query_that_ends_by_itself_is_left_alone(tmp_path: Path) -> None:
    """When Spark ends the query there is nothing to stop, and no stop file is needed."""
    query = MagicMock()
    query.awaitTermination.side_effect = [False, False, True]
    run_until_stopped(query, tmp_path / f"{STREAM}.stop")
    query.stop.assert_not_called()
    assert query.awaitTermination.call_count == 3


def test_a_failed_query_stops_the_job_loudly(tmp_path: Path) -> None:
    """A batch that fails ends the query with its error, and the job passes it on."""
    query = MagicMock()
    query.awaitTermination.side_effect = RuntimeError("batch 7 failed")
    with pytest.raises(RuntimeError, match="batch 7 failed"):
        run_until_stopped(query, tmp_path / f"{STREAM}.stop")


def archived(archive_dir: Path) -> bool:
    """True once the first test file is somewhere in the archive."""
    return any(archive_dir.rglob("events_000001_a.csv"))


def stop_once_recorded(stop_file: Path, files: int) -> threading.Thread:
    """Watch the database from a second thread; create the stop file once files are in.

    It gives up after three minutes and creates the stop file anyway, so a failing job
    fails the test instead of hanging it.

    Returns:
        The running thread.
    """

    def watch() -> None:
        """Poll the recorded files, then ask the job to stop."""
        deadline = time.monotonic() + 180
        with connect() as conn:
            while time.monotonic() < deadline:
                row = conn.execute(FILES_RECORDED, {"stream": STREAM}).fetchone()
                # End the read so the next poll sees the job's new commits
                conn.rollback()
                if row is not None and row[0] >= files:
                    break
                time.sleep(0.5)
        stop_file.touch()

    thread = threading.Thread(target=watch, daemon=True)
    thread.start()
    return thread


def test_a_whole_run_from_start_to_stop_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two files in two batches, each written once and archived, then a clean stop."""
    landing = tmp_path / "landing"
    landing.mkdir()
    for name, value in {
        "LANDING_DIR": str(landing),
        "CHECKPOINT_DIR": str(tmp_path / "checkpoints"),
        "STREAM_NAME": STREAM,
        "TRIGGER_SECONDS": "1",
        "MAX_FILES_PER_TRIGGER": "1",
    }.items():
        monkeypatch.setenv(name, value)
    write_feed_file(landing, "events_000001_a.csv", 3)
    write_feed_file(landing, "events_000002_b.csv", 2, first=10)
    settings = load_settings()
    settings.checkpoint_dir.mkdir()
    # Left over from an earlier stop: the job must remove it, or it would stop at once
    settings.stop_file.touch()
    watcher = stop_once_recorded(settings.stop_file, files=2)
    stream_events.main()
    watcher.join(timeout=5)
    assert not settings.stop_file.exists()
    assert last_finished_batch(settings.checkpoint_path) == 1
    with connect() as conn:
        events = conn.execute(EVENTS_WRITTEN, {"stream": STREAM}).fetchone()
    assert events == (5,)
    # Spark archives a batch's files when the next batch starts, on a thread of its own,
    # under the file's whole original path inside the archive folder
    deadline = time.monotonic() + 10
    while not archived(settings.archive_dir) and time.monotonic() < deadline:
        time.sleep(0.2)
    assert archived(settings.archive_dir)
