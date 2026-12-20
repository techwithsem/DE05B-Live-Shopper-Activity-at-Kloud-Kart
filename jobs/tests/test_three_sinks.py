"""tests for the three-sink comparison from reading chapter 17.1."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

import pytest

from kloudkart.db import connect
from tests.feed_files import write_feed_file
from three_sinks import NAIVE_TABLES, main, run, table

if TYPE_CHECKING:
    from pathlib import Path

SCRATCH_SCHEMAS = """
SELECT count(*) FROM information_schema.schemata WHERE schema_name LIKE 'three_sinks%'
"""


def test_wrong_arguments_print_the_usage(capsys: pytest.CaptureFixture[str]) -> None:
    """a folder and a whole number of files are needed."""
    assert main([]) == 2
    assert main(["folder", "ten"]) == 2
    assert "usage" in capsys.readouterr().err


def test_table_lines_up_the_two_loads() -> None:
    """one row per sink, with the numbers after the load and after the re-upload."""
    text = table([("plain append", 10, 10)], [("plain append", 20, 20)])
    assert "| plain append | 10 | 10 | 20 | 20 |" in text


@pytest.mark.container
@pytest.mark.usefixtures("test_schema")
def test_only_our_sink_survives_a_reupload(tmp_path: Path) -> None:
    """after a re-upload the naive sinks count twice; the project's sink does not."""
    write_feed_file(tmp_path, "events_000001_a.csv", 3)
    write_feed_file(tmp_path, "events_000002_b.csv", 2, first=10)
    with connect() as conn:
        conn.execute(NAIVE_TABLES.encode())
    text = run(tmp_path, 2)
    assert "| plain append | 5 | 5 | 10 | 10 |" in text
    assert "| key on the raw table only | 5 | 5 | 5 | 10 |" in text
    assert "| key + scoreboard from returning | 5 | 5 | 5 | 5 |" in text


@pytest.mark.container
def test_the_command_uses_a_scratch_schema_and_drops_it(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """the live tables are never touched: the run has its own schema and removes it after."""
    write_feed_file(tmp_path, "events_000001_a.csv", 3)
    with connect() as conn:
        before = conn.execute(SCRATCH_SCHEMAS).fetchone()
    assert main([str(tmp_path), "1"]) == 0
    with connect() as conn:
        after = conn.execute(SCRATCH_SCHEMAS).fetchone()
    assert after == before
    assert "PGOPTIONS" not in os.environ
    assert "| key + scoreboard from returning | 3 | 3 | 3 | 3 |" in capsys.readouterr().out
