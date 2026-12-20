"""tests that writing a batch twice changes nothing; they run in the container on postgresql."""

from __future__ import annotations

import pytest

from kloudkart.db import connect
from kloudkart.sink import STAGE_COLUMN_NAMES, Row, write_batch

pytestmark = [pytest.mark.container, pytest.mark.usefixtures("test_schema")]

STREAM = "events_test"
BASE = {
    "file_name": "events_000001_x.csv",
    "landed_at": "2026-12-20T10:01:00Z",
    "raw_line": "the line as it was",
    "is_header": "false",
    "reason": None,
    "event_id": "e-1",
    "event_time": "2026-12-20T10:00:00Z",
    "event_minute": "2026-12-20T10:00:00Z",
    "event_type": "purchase",
    "category": "Fashion",
    "session_id": "s-1",
    "customer_id": None,
    "product_id": "9001",
    "quantity": "1",
    "unit_price": "25.00",
    "device": "ios",
    "city": "Accra",
    "ab_variant": None,
    "is_late": "false",
    "row_hash": "content-1",
}


def stage_row(**changes: str | None) -> Row:
    """one staged row, as spark would hand it over, with a few values changed."""
    values = {**BASE, **changes}
    return tuple(values[name] for name in STAGE_COLUMN_NAMES)


def scalar(query: bytes) -> object:
    """run a query that returns one value."""
    with connect() as conn:
        row = conn.execute(query).fetchone()
    assert row is not None
    return row[0]


def totals() -> tuple[object, ...]:
    """events, scoreboard purchases and quarantine rows, to compare before and after."""
    return (
        scalar(b"SELECT count(*) FROM events"),
        scalar(b"SELECT coalesce(sum(purchase_count), 0) FROM scoreboard"),
        scalar(b"SELECT count(*) FROM quarantine"),
    )


TWO_PURCHASES = [stage_row(), stage_row(event_id="e-2", row_hash="content-2")]


def test_a_replayed_batch_is_skipped() -> None:
    """spark handing the same batch over again, after a crash, adds nothing."""
    write_batch(TWO_PURCHASES, 0, STREAM)
    write_batch(TWO_PURCHASES, 0, STREAM)
    assert totals() == (2, 2, 0)


def test_a_reupload_under_new_names_adds_nothing() -> None:
    """the same rows in new files get a new batch id; the key stops them, scoreboard included."""
    write_batch(TWO_PURCHASES, 0, STREAM)
    new_name = "events_000099_x.csv"
    reupload = [
        stage_row(file_name=new_name),
        stage_row(file_name=new_name, event_id="e-2", row_hash="content-2"),
    ]
    write_batch(reupload, 1, STREAM)
    assert totals() == (2, 2, 0)
    duplicates = scalar(b"SELECT duplicate_count FROM processed_files WHERE batch_id = 1")
    assert duplicates == 2


def test_a_reused_id_keeps_the_first_copy() -> None:
    """an old event_id carrying different content is quarantined; the first copy stays."""
    write_batch([stage_row()], 0, STREAM)
    write_batch([stage_row(file_name="events_000002_x.csv", row_hash="content-9")], 1, STREAM)
    assert totals() == (1, 1, 1)
    assert scalar(b"SELECT reason FROM quarantine") == "reused_event_id"
    assert scalar(b"SELECT row_hash FROM events") == "content-1"


def test_every_line_of_a_file_is_accounted_for() -> None:
    """header, written, duplicate and quarantined lines add up to the lines in the file."""
    batch = [
        stage_row(is_header="true", event_id="event_id"),
        stage_row(),
        stage_row(),
        stage_row(event_id="e-3", reason="bad_quantity", quantity="0"),
    ]
    write_batch(batch, 0, STREAM)
    counts = scalar(
        b"SELECT array[line_count, header_count, written_count, duplicate_count, quarantined_count]"
        b" FROM processed_files"
    )
    assert counts == [4, 1, 1, 1, 1]
