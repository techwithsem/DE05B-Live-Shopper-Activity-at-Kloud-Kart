"""Tests that the scoreboard follows one rule, live and rebuilt; they run in the container."""

from __future__ import annotations

import pytest
from psycopg import sql

import rebuild_scoreboard
from kloudkart.db import connect
from kloudkart.scoreboard import DEFAULT_TABLE, differences, totals
from kloudkart.sink import write_batch
from rebuild_scoreboard import rebuild
from tests.stage_rows import STREAM, stage_row

LIVE = sql.Identifier(DEFAULT_TABLE)

pytestmark = [pytest.mark.container, pytest.mark.usefixtures("test_schema")]

# Two minutes, two categories and all three event types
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
    """How many cells of a scoreboard table differ from a fresh count of events."""
    with connect() as conn:
        return len(conn.execute(differences(table)).fetchall())


def test_live_scoreboard_matches_a_recount() -> None:
    """The cells the live job builds batch by batch, file by file, equal a count of events."""
    write_batch(MIXED_BATCH[:2], 0, STREAM)
    write_batch(MIXED_BATCH[2:], 1, STREAM)
    assert differing_cells(DEFAULT_TABLE) == 0


def test_devices_get_their_own_rows_and_units_add_up() -> None:
    """Drill 2's rule: one row per device, and units purchased sum the quantities."""
    write_batch(
        [
            stage_row(quantity="3"),
            stage_row(event_id="e-2", row_hash="h-2", device="android", quantity="2"),
            stage_row(event_id="e-3", row_hash="h-3", device="android", event_type="view"),
        ],
        0,
        STREAM,
    )
    with connect() as conn:
        rows = conn.execute(
            sql.SQL(
                "SELECT device, view_count, purchase_count, units_purchased FROM {} ORDER BY device"
            ).format(LIVE)
        ).fetchall()
        sums = conn.execute(totals(DEFAULT_TABLE)).fetchone()
    assert rows == [("android", 1, 1, 2), ("ios", 0, 1, 3)]
    assert sums == (1, 0, 2, 5)
    assert differing_cells(DEFAULT_TABLE) == 0


def test_a_reupload_leaves_units_purchased_unchanged() -> None:
    """The same purchases sent again add no units, in a new file or as a replayed batch.

    Units are the column drill 2 added. A sum of quantities is what a duplicate would
    inflate: the 3 units of one purchase counted twice would show 6.
    """
    purchases = [
        stage_row(quantity="3"),
        stage_row(event_id="e-2", row_hash="h-2", device="android", quantity="2"),
    ]
    write_batch(purchases, 0, STREAM)
    new_name = "events_000099_x.csv"
    reupload = [
        stage_row(file_name=new_name, quantity="3"),
        stage_row(
            file_name=new_name, event_id="e-2", row_hash="h-2", device="android", quantity="2"
        ),
    ]
    write_batch(reupload, 1, STREAM)
    write_batch(purchases, 0, STREAM)
    with connect() as conn:
        sums = conn.execute(totals(DEFAULT_TABLE)).fetchone()
        duplicates = conn.execute(
            "SELECT duplicate_count FROM processed_files WHERE file_name = %(name)s",
            {"name": new_name},
        ).fetchone()
    assert sums == (0, 0, 2, 5)
    assert duplicates == (2,)
    assert differing_cells(DEFAULT_TABLE) == 0


def test_rebuild_repairs_a_wrong_scoreboard() -> None:
    """A rebuild throws away whatever the table held and counts events again."""
    write_batch(MIXED_BATCH, 0, STREAM)
    with connect() as conn:
        conn.execute(sql.SQL("UPDATE {} SET purchase_count = 99").format(LIVE))
    rows, sums = rebuild(DEFAULT_TABLE)
    assert (rows, sums) == (3, (1, 1, 2, 2))
    assert differing_cells(DEFAULT_TABLE) == 0


def test_rebuild_fills_a_new_table() -> None:
    """Drill 2: a new scoreboard table gets the full history from events in one go."""
    write_batch(MIXED_BATCH, 0, STREAM)
    with connect() as conn:
        conn.execute(sql.SQL("CREATE TABLE scoreboard_next (LIKE {} INCLUDING ALL)").format(LIVE))
    assert rebuild("scoreboard_next") == (3, (1, 1, 2, 2))
    assert differing_cells("scoreboard_next") == 0


def test_the_command_rebuilds_the_live_table_and_says_what_it_holds(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Run as a command, it puts the live table right and prints its totals."""
    write_batch([stage_row()], 0, STREAM)
    with connect() as conn:
        conn.execute(sql.SQL("UPDATE {} SET purchase_count = 99").format(LIVE))
    assert rebuild_scoreboard.main() == 0
    assert capsys.readouterr().out == (
        "rebuilt scoreboard_v3 from events: 1 rows; "
        "view_count 0, cart_add_count 0, purchase_count 1, units_purchased 1\n"
    )
    assert differing_cells(DEFAULT_TABLE) == 0
