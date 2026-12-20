"""tests that the scoreboard follows one rule, live and rebuilt; they run in the container."""

from __future__ import annotations

import pytest

from kloudkart.db import connect
from kloudkart.scoreboard import differences
from kloudkart.sink import write_batch
from rebuild_scoreboard import rebuild
from tests.stage_rows import STREAM, stage_row

pytestmark = [pytest.mark.container, pytest.mark.usefixtures("test_schema")]

# two minutes, two categories and all three event types
MIXED_BATCH = [
    stage_row(),
    stage_row(event_id="e-2", row_hash="h-2", event_type="view"),
    stage_row(
        file_name="events_000002_x.csv",
        event_id="e-3",
        row_hash="h-3",
        event_type="add_to_cart",
        category="Groceries",
    ),
    stage_row(
        file_name="events_000002_x.csv",
        event_id="e-4",
        row_hash="h-4",
        event_time="2026-12-20T10:01:59.999Z",
    ),
]


def differing_cells(table: str) -> int:
    """how many cells of a scoreboard table differ from a fresh count of events."""
    with connect() as conn:
        return len(conn.execute(differences(table)).fetchall())


def test_live_scoreboard_matches_a_recount() -> None:
    """the cells the live job builds batch by batch, file by file, equal a count of events."""
    write_batch(MIXED_BATCH[:2], 0, STREAM)
    write_batch(MIXED_BATCH[2:], 1, STREAM)
    assert differing_cells("scoreboard") == 0


def test_rebuild_repairs_a_wrong_scoreboard() -> None:
    """a rebuild throws away whatever the table held and counts events again."""
    write_batch(MIXED_BATCH, 0, STREAM)
    with connect() as conn:
        conn.execute(b"UPDATE scoreboard SET purchase_count = 99")
    rows, sums = rebuild("scoreboard")
    assert (rows, sums) == (3, (1, 1, 2))
    assert differing_cells("scoreboard") == 0


def test_rebuild_fills_a_new_table() -> None:
    """drill 2: a new scoreboard table gets the full history from events in one go."""
    write_batch(MIXED_BATCH, 0, STREAM)
    with connect() as conn:
        conn.execute(b"CREATE TABLE scoreboard_v2 (LIKE scoreboard INCLUDING ALL)")
    assert rebuild("scoreboard_v2") == (3, (1, 1, 2))
    assert differing_cells("scoreboard_v2") == 0
