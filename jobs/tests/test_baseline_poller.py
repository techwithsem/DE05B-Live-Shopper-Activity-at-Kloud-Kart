"""Tests for the plain Python poller; they run in the container on PostgreSQL."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

import baseline_poller
from baseline_poller import database_state, landed_files, run_once
from kloudkart.db import connect
from kloudkart.settings import Settings
from tests.feed_files import write_feed_file
from tests.loops import LoopStoppedError, sleep_then_stop

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = [pytest.mark.container, pytest.mark.usefixtures("test_schema")]

STREAM = "poller_test"


def poller_settings(landing: Path, max_files: int = 50) -> Settings:
    """Settings for a poller watching a scratch landing folder."""
    return Settings(landing, landing / "cp", STREAM, "scoreboard_v3", 1, max_files, 30)


def test_a_round_writes_new_files_and_archives_them(tmp_path: Path) -> None:
    """Every new file is written once and moved to the archive; a second round finds none."""
    write_feed_file(tmp_path, "events_000001_a.csv", 2)
    write_feed_file(tmp_path, "events_000002_b.csv", 3, first=10)
    settings = poller_settings(tmp_path)
    assert run_once(settings) == 2
    assert landed_files(tmp_path) == []
    assert sorted(path.name for path in settings.archive_dir.iterdir()) == [
        "events_000001_a.csv",
        "events_000002_b.csv",
    ]
    assert run_once(settings) == 0
    done, next_batch = database_state(STREAM)
    assert done == {"events_000001_a.csv", "events_000002_b.csv"}
    assert next_batch == 1
    with connect() as conn:
        row = conn.execute("SELECT count(*) FROM events").fetchone()
    assert row is not None
    assert row[0] == 5


def test_a_file_written_before_a_crash_is_only_moved(tmp_path: Path) -> None:
    """A file already recorded but still in the folder is archived, not written again."""
    write_feed_file(tmp_path, "events_000001_a.csv", 2)
    settings = poller_settings(tmp_path)
    run_once(settings)
    # Put it back, as if the crash came after the commit but before the move
    (settings.archive_dir / "events_000001_a.csv").rename(tmp_path / "events_000001_a.csv")
    assert run_once(settings) == 0
    assert landed_files(tmp_path) == []


def test_a_round_takes_at_most_the_file_limit(tmp_path: Path) -> None:
    """The oldest files go first, and no more than the limit in one round."""
    for number in range(1, 4):
        write_feed_file(tmp_path, f"events_00000{number}_x.csv", 1, first=number)
    settings = poller_settings(tmp_path, max_files=2)
    assert run_once(settings) == 2
    assert run_once(settings) == 1


def test_the_loop_writes_the_waiting_file_then_rests(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A round writes what is waiting; with nothing more to do, it rests until the trigger."""
    write_feed_file(tmp_path, "events_000001_a.csv", 2)
    monkeypatch.setenv("LANDING_DIR", str(tmp_path))
    monkeypatch.setenv("STREAM_NAME", STREAM)
    pauses: list[float] = []
    monkeypatch.setattr(baseline_poller, "sleep", sleep_then_stop(1, pauses))
    with pytest.raises(LoopStoppedError):
        baseline_poller.main()
    assert database_state(STREAM) == ({"events_000001_a.csv"}, 1)
    assert 0 <= pauses[0] <= 5
