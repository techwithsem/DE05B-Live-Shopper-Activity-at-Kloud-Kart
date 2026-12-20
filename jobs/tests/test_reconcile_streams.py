"""tests for choosing which streams to reconcile; they run in the container on postgresql."""

from __future__ import annotations

import pytest

import reconcile
import reconcile_topic
from kloudkart.db import connect
from kloudkart.sink import write_batch
from reconcile import chosen_streams
from tests.stage_rows import stage_row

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
