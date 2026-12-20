"""tests for choosing which streams to reconcile; they run in the container on postgresql."""

from __future__ import annotations

import pytest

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
