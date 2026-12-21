"""Tests for Spark's cleaning rules; they run inside the Spark container."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import TYPE_CHECKING

import pytest

from kloudkart.clean import as_text, clean_lines
from kloudkart.clean_rows import clean_line
from kloudkart.sink import STAGE_COLUMN_NAMES
from tests.cleaning_cases import CASES, GOOD, with_field

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

pytestmark = pytest.mark.container

LANDED = datetime(2026, 12, 20, 10, 1, tzinfo=timezone.utc)
FILE = "events_000001_x.csv"


def clean(spark: SparkSession, *lines: str) -> list[dict[str, str | None]]:
    """Run Spark's cleaning step on lines from one file and return each stage row as text."""
    frame = spark.createDataFrame(
        [(line, FILE, LANDED) for line in lines],
        "raw_line string, file_name string, landed_at timestamp",
    )
    rows = as_text(clean_lines(frame, late_after_minutes=30), STAGE_COLUMN_NAMES).collect()
    return [row.asDict() for row in rows]


@pytest.mark.parametrize(("line", "expected"), CASES)
def test_cases(spark: SparkSession, line: str, expected: dict[str, str | None]) -> None:
    """Every shared case gives the expected stage values."""
    (row,) = clean(spark, line)
    assert {name: row[name] for name in expected} == expected


def test_spark_and_python_give_the_same_rows(spark: SparkSession) -> None:
    """Both cleaners produce identical stage rows, fingerprints included."""
    lines = [line for line, _ in CASES]
    from_spark = [tuple(row.values()) for row in clean(spark, *lines)]
    from_python = [clean_line(line, FILE, LANDED, 30) for line in lines]
    assert from_spark == from_python


def test_fingerprint_ignores_only_the_event_id(spark: SparkSession) -> None:
    """The same event under another id has the same fingerprint; other content does not."""
    first, other_id, other_time = clean(
        spark, GOOD, with_field(0, "e-9"), with_field(1, "2026-12-20 08:00:00")
    )
    assert first["row_hash"] == other_id["row_hash"] != other_time["row_hash"]
