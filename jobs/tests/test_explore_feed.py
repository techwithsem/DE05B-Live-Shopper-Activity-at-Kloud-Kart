"""Tests for the feed profiler, on tiny made-up files."""

from __future__ import annotations

import os
from datetime import datetime, timezone
from typing import TYPE_CHECKING

from explore_feed import (
    Table,
    event_id_table,
    main,
    parse_time,
    read_feed,
    reused_id_table,
    split_runs,
    time_shape,
)
from kloudkart.schema import FEED_COLUMNS

if TYPE_CHECKING:
    from pathlib import Path

    import pytest

HEADER = ",".join(FEED_COLUMNS)
LINE_A = "e-1,2026-12-20 10:00:00,s-1,,9001,Fashion,view,1,25.00,GHS,ios,Accra"
LINE_B = "e-2,2026-12-20 10:00:05,s-1,,9001,Fashion,add_to_cart,1,25.00,GHS,ios,Accra"


def write(folder: Path, name: str, lines: list[str], landed: float) -> None:
    """Write a feed file and set when it landed."""
    path = folder / name
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    os.utime(path, (landed, landed))


def as_dict(table: Table) -> dict[object, object]:
    """The first two columns of a report table, as a dictionary."""
    return {row[0]: row[1] for row in table.rows}


def test_time_shapes_and_parsing() -> None:
    """The four layouts are named and read as UTC; broken values give None."""
    expected = datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc)
    assert parse_time("2026-12-20 10:00:00") == expected
    assert parse_time("2026-12-20T10:00:00+00:00") == expected
    assert parse_time("20/12/2026 10:00") == expected
    assert parse_time(str(int(expected.timestamp() * 1000))) == expected
    assert time_shape("not_a_date") == "other: 'not_a_date'"
    assert parse_time("0000-00-00 00:00:00") is None
    assert parse_time("2026-13-45 99:99:99") is None


def test_headerless_file_keeps_its_first_line(tmp_path: Path) -> None:
    """A file with no header still yields every line as data."""
    write(tmp_path, "events_000001_x.csv", [HEADER, LINE_A], 1_000)
    write(tmp_path, "events_000002_x.csv", [LINE_B], 1_003)
    files = read_feed(tmp_path)
    assert [f.has_header for f in files] == [True, False]
    assert [len(f.lines) for f in files] == [1, 1]


def test_runs_split_on_quiet_gaps(tmp_path: Path) -> None:
    """A gap of more than 30 seconds between files starts a new run."""
    for number, landed in enumerate((1_000, 1_003, 1_006, 2_000), start=1):
        write(tmp_path, f"events_{number:06d}_x.csv", [LINE_A], landed)
    assert [len(run) for run in split_runs(read_feed(tmp_path))] == [3, 1]


def test_reused_id_is_told_apart_from_a_true_repeat(tmp_path: Path) -> None:
    """Same id and same content is a repeat; same id with other content is a reused id."""
    reused = "e-1" + LINE_B[3:]
    write(tmp_path, "events_000001_x.csv", [LINE_A], 1_000)
    write(tmp_path, "events_000002_x.csv", [LINE_A, LINE_B, reused], 1_003)
    files = read_feed(tmp_path)
    lines = [line for f in files for line in f.lines]
    kinds = as_dict(event_id_table(lines))
    assert kinds["'repeat in a later file, same content'"] == 1
    assert kinds["'repeat in a later file, different content'"] == 1
    assert as_dict(reused_id_table(lines)) == {"'copies another line of its own file'": 1}


MIXED_LINES = (
    "e-1,2026-12-20 10:00:01,s-1,c-1,9001,Fashion,view,1,25.00,GHS,ios,Accra",
    "e-2,2026-12-20T10:00:02+00:00,s-1,c-1,9001,fashion,add_to_cart,2,25.00,GHS,ios,Accra",
    'e-3,1797760803000,s-1,,9001,Fashion,checkout,2,2500,GHp,ios,"Accra, Greater Accra"',
    "e-4,20/12/2026 10:00,s-2,,9002,Groceries ,purchase,0,N/A,GHS,android,Kumasi",
    "e-5,not_a_date,s-3,c-2,,Appliances,page_view,1,99.00,GHS,web",
    "e-1,2026-12-20 10:00:01,s-1,c-1,9001,Fashion,view,1,25.00,GHS,ios,Accra",
)


def test_the_whole_report_runs_on_a_mixed_feed(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A feed with every kind of defect, a re-upload and a headerless file gives a report."""
    body = "\n".join(MIXED_LINES) + "\n"
    header = ",".join(FEED_COLUMNS) + "\n"
    (tmp_path / "events_000001_20261220T100005.csv").write_text(header + body, encoding="utf-8")
    (tmp_path / "events_000002_20261220T100010.csv").write_text(body, encoding="utf-8")
    # The same content again under a new name: a re-upload
    (tmp_path / "events_000003_20261220T110000.csv").write_text(header + body, encoding="utf-8")
    assert main([str(tmp_path)]) == 0
    report = capsys.readouterr().out
    assert report.startswith("# Feed profile: 3 files, 1 of them re-uploaded copies")
    assert report.count("### ") >= 10


def test_wrong_arguments_and_an_empty_folder(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """No folder is a usage error; a folder without feed files says so."""
    assert main([]) == 2
    assert main([str(tmp_path)]) == 1
    assert "no events_*.csv" in capsys.readouterr().err
