"""the same cleaning rules as clean.py, in plain python, for the design that runs without spark.

jobs/baseline_poller.py uses it. both cleaners are tested against one shared list of
cases (jobs/tests/cleaning_cases.py), so they cannot quietly drift apart.
"""

from __future__ import annotations

import csv
import hashlib
import math
import re
from datetime import datetime, timezone
from decimal import ROUND_HALF_UP, Decimal

from kloudkart.schema import CATEGORY_SPELLINGS, EVENT_TYPE_SPELLINGS, EXTRA_COLUMN, FEED_COLUMNS

TIME_LAYOUTS = ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S%z", "%d/%m/%Y %H:%M")
EPOCH_MS = re.compile(r"^[0-9]{13}$")
PLAIN_PRICE = re.compile(r"^[0-9]{1,9}(\.[0-9]{1,2})?$")
WHOLE_NUMBER = re.compile(r"^[+-]?[0-9]{1,9}$")
CENT = Decimal("0.01")
COLUMNS = (*FEED_COLUMNS, EXTRA_COLUMN)

Fields = dict[str, str | None]


def split_line(line: str) -> Fields:
    """split one csv line into named fields; missing or empty fields are none, as in spark."""
    values = next(csv.reader([line]), [])
    return {
        name: (values[i] or None) if i < len(values) else None for i, name in enumerate(COLUMNS)
    }


def blank_to_none(value: str | None) -> str | None:
    """trim spaces and treat an empty value as missing."""
    trimmed = value.strip(" ") if value is not None else None
    return trimmed or None


def parse_event_time(raw: str | None) -> datetime | None:
    """read the four time layouts the feed uses, as utc; anything else gives none."""
    text = blank_to_none(raw)
    if text is None:
        return None
    if EPOCH_MS.match(text):
        return datetime.fromtimestamp(int(text) / 1000, tz=timezone.utc)
    for layout in TIME_LAYOUTS:
        try:
            parsed = datetime.strptime(text, layout)  # noqa: DTZ007 - utc is set just below
        except ValueError:
            continue
        return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed
    return None


def parse_price(raw: str | None, currency: str | None) -> Decimal | None:
    """the unit price in cedis, pesewas divided by 100; text that is not a number gives none."""
    text = blank_to_none(raw)
    unit = (blank_to_none(currency) or "").upper()
    if text is None or not PLAIN_PRICE.match(text) or unit not in {"GHS", "GHP"}:
        return None
    price = Decimal(text) / (100 if unit == "GHP" else 1)
    return price.quantize(CENT, rounding=ROUND_HALF_UP)


def whole_number(raw: str | None) -> int | None:
    """a whole number, or none when the value is anything else."""
    text = blank_to_none(raw)
    return int(text) if text is not None and WHOLE_NUMBER.match(text) else None


def lookup(spellings: dict[str, str], raw: str | None) -> str | None:
    """the one clean spelling of a value, ignoring case and spaces; unknown values give none."""
    return spellings.get((raw or "").strip(" ").lower())


def clean_fields(fields: Fields) -> dict[str, object]:
    """the cleaned values of one line, before any rule is checked."""
    city = blank_to_none(fields["city"])
    return {
        "event_id": blank_to_none(fields["event_id"]),
        "event_time": parse_event_time(fields["event_time"]),
        "event_type": lookup(EVENT_TYPE_SPELLINGS, fields["event_type"]),
        "category": lookup(CATEGORY_SPELLINGS, fields["category"]),
        "session_id": blank_to_none(fields["session_id"]),
        "customer_id": blank_to_none(fields["customer_id"]),
        "product_id": whole_number(fields["product_id"]),
        "quantity": whole_number(fields["quantity"]),
        "unit_price": parse_price(fields["unit_price"], fields["currency"]),
        "device": blank_to_none(fields["device"]),
        "city": blank_to_none(city.split(",")[0]) if city else None,
        "ab_variant": blank_to_none(fields[EXTRA_COLUMN]),
    }


def reason_for(row: dict[str, object]) -> str | None:
    """name the first rule a row breaks, in the same order as clean.py."""
    quantity = row["quantity"]
    rules = (
        ("cut_short", row["city"] is None),
        ("missing_event_id", row["event_id"] is None),
        ("bad_event_time", row["event_time"] is None),
        ("unknown_event_type", row["event_type"] is None),
        ("unknown_category", row["category"] is None),
        ("bad_quantity", not isinstance(quantity, int) or quantity <= 0),
    )
    return next((code for code, broken in rules if broken), None)


def as_spark_text(value: object) -> str:
    """write a value the way spark casts it to text, so fingerprints match spark's."""
    if value is None:
        return ""
    if isinstance(value, datetime):
        text = value.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f").rstrip("0")
        return text.rstrip(".")
    return str(value)


def fingerprint(row: dict[str, object]) -> str:
    """the same fingerprint as clean.py: what the event says, without its id."""
    names = [name for name in FEED_COLUMNS if name not in {"event_id", "currency"}]
    joined = "|".join(as_spark_text(row[name]) for name in names)
    return hashlib.sha256(joined.encode("utf-8")).hexdigest()


def iso(moment: datetime) -> str:
    """a utc time in the layout the stage table reads."""
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def lateness_flag(landed: datetime, event_time: object, late_after_minutes: int) -> str | None:
    """'true' when the event landed more than the limit after it happened, as in clean.py."""
    if not isinstance(event_time, datetime):
        return None
    late = math.floor(landed.timestamp()) - math.floor(event_time.timestamp())
    return "true" if late > late_after_minutes * 60 else "false"


def clean_line(
    line: str, file_name: str, landed: datetime, late_after_minutes: int
) -> tuple[str | None, ...]:
    """clean one raw line into the stage row the batch writer expects, all as text."""
    fields = split_line(line)
    is_header = fields["event_id"] == "event_id"
    row = clean_fields(fields)
    event_time = row["event_time"]
    minute = (
        event_time.replace(second=0, microsecond=0) if isinstance(event_time, datetime) else None
    )
    text = {name: None if value is None else as_spark_text(value) for name, value in row.items()}
    return (
        file_name,
        iso(landed),
        line,
        "true" if is_header else "false",
        None if is_header else reason_for(row),
        text["event_id"],
        iso(event_time) if isinstance(event_time, datetime) else None,
        iso(minute) if minute else None,
        text["event_type"],
        text["category"],
        text["session_id"],
        text["customer_id"],
        text["product_id"],
        text["quantity"],
        text["unit_price"],
        text["device"],
        text["city"],
        text["ab_variant"],
        lateness_flag(landed, event_time, late_after_minutes),
        fingerprint(row),
    )
