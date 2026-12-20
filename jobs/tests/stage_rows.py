"""staged rows for the database tests, as spark would hand them to the batch writer."""

from __future__ import annotations

from kloudkart.sink import STAGE_COLUMN_NAMES, Row

STREAM = "events_test"
BASE = {
    "file_name": "events_000001_x.csv",
    "landed_at": "2026-12-20T10:01:00Z",
    "raw_line": "the line as it was",
    "is_header": "false",
    "reason": None,
    "event_id": "e-1",
    "event_time": "2026-12-20T10:00:00Z",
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
