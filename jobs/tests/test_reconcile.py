"""tests for the reconciliation checks that need no database."""

from __future__ import annotations

from typing import TYPE_CHECKING

from reconcile import compare_files, compare_totals, count_lines

if TYPE_CHECKING:
    from pathlib import Path


def test_lines_are_counted_like_spark(tmp_path: Path) -> None:
    """windows line endings count once, and a last line with no newline still counts."""
    path = tmp_path / "events_000001_x.csv"
    path.write_bytes(b"a,b\r\nc,d\r\n")
    assert count_lines(path) == 2
    path.write_bytes(b"a,b\r\nc,d")
    assert count_lines(path) == 2
    path.write_bytes(b"")
    assert count_lines(path) == 0


def test_a_file_read_before_it_was_complete_is_reported() -> None:
    """a file that grew after spark read it shows up, as do files not processed yet."""
    problems = compare_files({"a.csv": 80, "b.csv": 60, "c.csv": 10}, {"a.csv": 80, "b.csv": 41})
    assert problems == [
        "1 landed file(s) not processed yet, first c.csv",
        "b.csv: 60 lines on disk, 41 were read",
    ]


def test_totals_balance_or_say_why_not() -> None:
    """matching totals give no problems; a missing event is named."""
    _, problems = compare_totals((10, 1, 7, 1, 1, 7, 1))
    assert not problems
    _, problems = compare_totals((10, 1, 7, 1, 1, 6, 1))
    assert problems == ["events table holds 6 rows from this stream, files say 7"]
