"""tests for the plain-python cleaner; they run on the host."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from kloudkart.clean_rows import clean_line
from kloudkart.sink import STAGE_COLUMN_NAMES
from tests.cleaning_cases import CASES, GOOD, with_field

LANDED = datetime(2026, 12, 20, 10, 1, tzinfo=timezone.utc)


def clean(line: str) -> dict[str, str | None]:
    """clean one line and name its stage values."""
    return dict(zip(STAGE_COLUMN_NAMES, clean_line(line, "f.csv", LANDED, 30), strict=True))


@pytest.mark.parametrize(("line", "expected"), CASES)
def test_cases(line: str, expected: dict[str, str | None]) -> None:
    """every shared case gives the expected stage values."""
    row = clean(line)
    assert {name: row[name] for name in expected} == expected


def test_fingerprint_ignores_only_the_event_id() -> None:
    """the same event under another id has the same fingerprint; other content does not."""
    first, other_id = clean(GOOD), clean(with_field(0, "e-9"))
    other_time = clean(with_field(1, "2026-12-20 08:00:00"))
    assert first["row_hash"] == other_id["row_hash"] != other_time["row_hash"]
