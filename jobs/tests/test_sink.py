"""Tests that writing a batch twice changes nothing; they run in the container on PostgreSQL."""

from __future__ import annotations

import pytest

from kloudkart.db import connect
from kloudkart.sink import write_batch
from tests.stage_rows import STREAM, stage_row

pytestmark = [pytest.mark.container, pytest.mark.usefixtures("test_schema")]


def scalar(query: bytes) -> object:
    """Run a query that returns one value."""
    with connect() as conn:
        row = conn.execute(query).fetchone()
    assert row is not None
    return row[0]


def totals() -> tuple[object, ...]:
    """Events, scoreboard purchases and quarantine rows, to compare before and after."""
    return (
        scalar(b"SELECT count(*) FROM events"),
        scalar(b"SELECT coalesce(sum(purchase_count), 0) FROM scoreboard_v3"),
        scalar(b"SELECT count(*) FROM quarantine"),
    )


TWO_PURCHASES = [stage_row(), stage_row(event_id="e-2", row_hash="content-2")]


def test_a_replayed_batch_is_skipped() -> None:
    """Spark handing the same batch over again, after a crash, adds nothing."""
    write_batch(TWO_PURCHASES, 0, STREAM)
    write_batch(TWO_PURCHASES, 0, STREAM)
    assert totals() == (2, 2, 0)


def test_a_reupload_under_new_names_adds_nothing() -> None:
    """The same rows in new files get a new batch id; the key stops them, scoreboard included."""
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


def test_an_old_id_on_a_new_event_is_kept() -> None:
    """A later run reusing an old event_id for a different event adds that event."""
    write_batch([stage_row()], 0, STREAM)
    write_batch([stage_row(file_name="events_000500_x.csv", row_hash="content-9")], 1, STREAM)
    assert totals() == (2, 2, 0)


def test_a_resent_copy_is_quarantined() -> None:
    """An old id carrying a copy of another event's content is not counted twice."""
    write_batch([stage_row()], 0, STREAM)
    later = "events_000002_x.csv"
    write_batch(
        [
            stage_row(file_name=later, event_id="e-2", row_hash="content-2"),
            stage_row(file_name=later, event_id="e-1", row_hash="content-2"),
        ],
        1,
        STREAM,
    )
    assert totals() == (2, 2, 1)
    assert scalar(b"SELECT reason FROM quarantine") == "resent_copy"


def test_a_reupload_of_a_resent_copy_adds_nothing() -> None:
    """The same file under a new name keeps the same row and quarantines the same copy."""
    write_batch([stage_row()], 0, STREAM)
    for batch_id, name in enumerate(("events_000002_x.csv", "events_000099_x.csv"), start=1):
        copy_and_twin = [
            stage_row(file_name=name, event_id="e-1", row_hash="content-2"),
            stage_row(file_name=name, event_id="e-2", row_hash="content-2"),
        ]
        write_batch(copy_and_twin, batch_id, STREAM)
    assert totals() == (2, 2, 2)


def test_an_exact_copy_of_a_resent_copy_is_quarantined_too() -> None:
    """A row, its exact copy and a re-sent twin in one file: the copy follows its row.

    Found live in batch 456 (file events_000961): the re-sent rule kept the twin and
    quarantined the row, and the row's exact copy was left with no outcome.
    """
    write_batch(
        [stage_row(row_hash="content-8"), stage_row(event_id="e-2", row_hash="content-9")],
        0,
        STREAM,
    )
    later = "events_000961_x.csv"
    write_batch(
        [
            stage_row(file_name=later, event_id="e-2", row_hash="content-1"),
            stage_row(file_name=later, event_id="e-1", row_hash="content-1"),
            stage_row(file_name=later, event_id="e-1", row_hash="content-1"),
        ],
        1,
        STREAM,
    )
    assert totals() == (3, 3, 2)
    reasons = scalar(b"SELECT array_agg(DISTINCT reason) FROM quarantine")
    assert reasons == ["resent_copy"]


def test_same_content_under_fresh_ids_is_kept() -> None:
    """Two genuine events can say the same thing, such as two views in one second."""
    write_batch([stage_row(), stage_row(event_id="e-2")], 0, STREAM)
    assert totals() == (2, 2, 0)


def test_every_line_of_a_file_is_accounted_for() -> None:
    """Header, written, duplicate and quarantined lines add up to the lines in the file."""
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


def test_a_batch_split_over_two_micro_batches_is_recorded_once() -> None:
    """On a topic one feed batch can arrive in two parts; its file row adds both parts up."""
    write_batch([stage_row()], 0, STREAM)
    write_batch([stage_row(event_id="e-2", row_hash="content-2")], 1, STREAM)
    with connect() as conn:
        row = conn.execute(
            b"SELECT batch_id, line_count, written_count FROM processed_files"
        ).fetchone()
    assert row == (1, 2, 2)
