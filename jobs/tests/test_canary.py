"""Tests for the canary file that times the pipeline end to end."""

from __future__ import annotations

import threading
import time
from typing import TYPE_CHECKING

import pytest

import canary
from kloudkart.schema import FEED_COLUMNS
from kloudkart.sink import write_batch
from tests.stage_rows import STREAM, stage_row

if TYPE_CHECKING:
    from pathlib import Path


def test_canary_is_one_header_line_with_no_hidden_file_left(tmp_path: Path) -> None:
    """The canary adds no event, and the hidden file is renamed, never left behind."""
    name = canary.drop_canary(tmp_path)
    assert name.startswith("canary_")
    assert [path.name for path in tmp_path.iterdir()] == [name]
    assert (tmp_path / name).read_text(encoding="utf-8") == ",".join(FEED_COLUMNS) + "\n"


@pytest.mark.container
@pytest.mark.usefixtures("test_schema")
def test_waits_until_the_file_is_recorded(monkeypatch: pytest.MonkeyPatch) -> None:
    """A recorded file is found at once; a file never recorded gives up with None."""
    monkeypatch.setattr(canary, "GIVE_UP_SECONDS", 0.3)
    monkeypatch.setattr(canary, "POLL_SECONDS", 0.1)
    write_batch([stage_row(file_name="canary_x.csv")], 0, STREAM)
    seconds = canary.wait_until_queryable(STREAM, "canary_x.csv")
    assert seconds is not None
    assert seconds < 0.3
    assert canary.wait_until_queryable(STREAM, "canary_never.csv") is None


def record_the_canary_when_it_lands(landing: Path) -> None:
    """Stand in for the job: record the first canary file as soon as it appears."""
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        names = [path.name for path in landing.glob("canary_*.csv")]
        if names:
            write_batch([stage_row(file_name=names[0], is_header="true")], 0, STREAM)
            return
        time.sleep(0.05)


@pytest.mark.container
@pytest.mark.usefixtures("test_schema")
def test_the_command_reports_the_time_to_queryable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The canary is dropped, the stand-in job records it, and the time is printed."""
    monkeypatch.setenv("LANDING_DIR", str(tmp_path))
    monkeypatch.setenv("STREAM_NAME", STREAM)
    job = threading.Thread(target=record_the_canary_when_it_lands, args=(tmp_path,), daemon=True)
    job.start()
    assert canary.main() == 0
    job.join(timeout=5)
    assert "queryable after" in capsys.readouterr().out


@pytest.mark.container
@pytest.mark.usefixtures("test_schema")
def test_the_command_gives_up_when_no_job_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """With no job to record the canary, it says so and exits with 1."""
    monkeypatch.setenv("LANDING_DIR", str(tmp_path))
    monkeypatch.setenv("STREAM_NAME", STREAM)
    monkeypatch.setattr(canary, "GIVE_UP_SECONDS", 0.3)
    assert canary.main() == 1
    assert "not queryable after 0.3 s" in capsys.readouterr().out
