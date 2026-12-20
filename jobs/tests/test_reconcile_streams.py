"""tests for the reconciliation from the command line; they run in the container on postgresql."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

import reconcile
import reconcile_topic
from baseline_poller import run_once
from kloudkart.db import connect
from kloudkart.settings import load_settings
from kloudkart.sink import write_batch
from reconcile import chosen_streams
from tests.feed_files import write_feed_file
from tests.stage_rows import stage_row

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = [pytest.mark.container, pytest.mark.usefixtures("test_schema")]


def test_all_finds_every_stream_on_record() -> None:
    """after a switch, --all checks the old and the new stream together."""
    write_batch([stage_row()], 0, "events_old")
    write_batch([stage_row(file_name="events_000002_x.csv", event_id="e-2")], 0, "events_new")
    with connect() as conn:
        assert chosen_streams(conn, ["--all"], "events_new") == ["events_new", "events_old"]
        assert chosen_streams(conn, ["events_old"], "events_new") == ["events_old"]
        assert chosen_streams(conn, [], "events_new") == ["events_new"]


def test_all_keeps_folder_and_topic_streams_apart() -> None:
    """each kind of stream is counted against its own source, never the other's."""
    write_batch([stage_row()], 0, "events_v3")
    write_batch([stage_row(file_name="events_000002_x.csv", event_id="e-2")], 0, "kafka_v1")
    with connect() as conn:
        assert chosen_streams(conn, ["--all"], "events_v3") == ["events_v3"]
        assert chosen_streams(conn, ["--all"], "kafka_v1", topic=True) == ["kafka_v1"]


def test_each_tool_refuses_the_other_source(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """reconcile.py checks folders and reconcile_topic.py topics; each says so and stops."""
    monkeypatch.setenv("STREAM_NAME", "kafka_v1")
    assert reconcile.main([]) == 2
    monkeypatch.setenv("STREAM_NAME", "events_v3")
    assert reconcile_topic.main([]) == 2
    err = capsys.readouterr().err
    assert "reconcile_topic.py" in err
    assert "set STREAM_NAME to a topic stream" in err


def land_one_written_file(landing: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """land one file and write it with the plain python poller, into the test schema.

    called from the test body, so test_schema is always in place first.
    """
    monkeypatch.setenv("LANDING_DIR", str(landing))
    monkeypatch.setenv("STREAM_NAME", "poller_test")
    write_feed_file(landing, "events_000001_a.csv", 2)
    run_once(load_settings())


def test_balanced_until_a_new_file_lands(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """every line accounted for says balanced; a file not yet read is named, with exit 1."""
    land_one_written_file(tmp_path, monkeypatch)
    assert reconcile.main(["--all"]) == 0
    assert capsys.readouterr().out.endswith("balanced\n")
    write_feed_file(tmp_path, "events_000002_b.csv", 1, first=10)
    assert reconcile.main(["--all"]) == 1
    out = capsys.readouterr().out
    assert "1 landed file(s) not processed yet, first events_000002_b.csv" in out


def test_a_scoreboard_changed_by_hand_is_caught(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """a scoreboard cell that no longer matches a recount of the events is reported."""
    land_one_written_file(tmp_path, monkeypatch)
    with connect() as conn:
        conn.execute("UPDATE scoreboard_v3 SET view_count = view_count + 1")
    assert reconcile.main(["--all"]) == 1
    assert "1 scoreboard_v3 cell(s) differ from a recount of events" in capsys.readouterr().out


def test_a_folder_file_read_by_two_streams_counts_once(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """a new checkpoint may read a file the old stream had not archived; it reads it whole."""
    name = "events_000001_a.csv"
    write_batch([stage_row(file_name=name)], 0, "events_old")
    write_batch([stage_row(file_name=name)], 0, "events_new")
    monkeypatch.setenv("STREAM_NAME", "events_new")
    assert reconcile.reconcile(["--all"], load_settings(), {name: 1}, "on disk") == 0
    assert capsys.readouterr().out.endswith("balanced\n")


def test_a_topic_batch_split_over_two_streams_adds_up(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """a resumed stream reads the rest of a batch the old one began; a re-read shows double."""
    name = "events_000001_a.csv"
    write_batch([stage_row(file_name=name)], 0, "kafka_old")
    rest = [stage_row(file_name=name, event_id="e-2", row_hash="content-2")]
    write_batch(rest, 0, "kafka_new")
    monkeypatch.setenv("STREAM_NAME", "kafka_new")
    assert reconcile.reconcile(["--all"], load_settings(), {name: 2}, "on the topic") == 0
    assert reconcile.reconcile(["--all"], load_settings(), {name: 1}, "on the topic") == 1
    assert f"{name}: 1 lines on the topic, 2 were read" in capsys.readouterr().out
