"""turn raw feed lines into clean rows, or into quarantine rows that say why.

only spark's built-in functions are used, never python udfs, so the work stays inside
spark's engine (reading chapter 6.1). the findings behind every rule are in
docs/data_findings.md.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from kloudkart.schema import (
    CATEGORY_SPELLINGS,
    EVENT_TYPE_SPELLINGS,
    FEED_COLUMNS,
    FEED_SCHEMA_DDL,
)

# the text layouts of event_time, all utc; epoch milliseconds are read separately
TIME_LAYOUTS = ("yyyy-MM-dd HH:mm:ss", "yyyy-MM-dd'T'HH:mm:ssXXX", "dd/MM/yyyy HH:mm")

# the fingerprint covers what the event says: not its id, and not the currency, which
# is already folded into unit_price
FINGERPRINT_COLUMNS = tuple(name for name in FEED_COLUMNS if name not in {"event_id", "currency"})

TIMESTAMP_LAYOUT = "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"


def _blank_to_null(value: Column) -> Column:
    """trim a text value and treat an empty one as missing."""
    return F.nullif(F.trim(value), F.lit(""))


def _lookup(spellings: dict[str, str], value: Column) -> Column:
    """map a value to its one clean spelling, ignoring case and spaces; unknown values give null."""
    pairs = [F.lit(part) for pair in spellings.items() for part in pair]
    return F.try_element_at(F.create_map(*pairs), F.lower(F.trim(value)))


def parse_event_time(raw: Column) -> Column:
    """read the four time layouts the feed uses; anything else gives null."""
    text = F.trim(raw)
    from_epoch = F.when(text.rlike(r"^[0-9]{13}$"), F.timestamp_millis(text.try_cast("long")))
    from_layouts = [F.try_to_timestamp(text, F.lit(layout)) for layout in TIME_LAYOUTS]
    return F.coalesce(from_epoch, *from_layouts)


def parse_price(price: Column, currency: Column) -> Column:
    """the unit price in cedis; pesewa prices are divided by 100.

    anything that is not a plain number gives null: the text values in the feed ("N/A",
    "GHS 240.00", "1,240.00") are the same few strings on many different products, so they
    are placeholders, not prices.

    Returns:
        a decimal column of cedis, null when the price or the currency is not usable.
    """
    text = F.trim(price)
    number = F.when(text.rlike(r"^[0-9]{1,9}(\.[0-9]{1,2})?$"), text.try_cast("decimal(14,2)"))
    unit = F.upper(F.trim(currency))
    cedis = F.when(unit == "GHS", number).when(unit == "GHP", number / F.lit(100))
    return cedis.try_cast("decimal(12,2)")


def _reason() -> Column:
    """name the first rule a row breaks; a clean row or a header line gets null."""
    rules = (
        # a row cut short loses its last column first, and city is the last one
        ("cut_short", F.col("city").isNull()),
        ("missing_event_id", F.col("event_id").isNull()),
        ("bad_event_time", F.col("event_time").isNull()),
        ("unknown_event_type", F.col("event_type").isNull()),
        ("unknown_category", F.col("category").isNull()),
        ("bad_quantity", F.col("quantity").isNull() | (F.col("quantity") <= 0)),
    )
    reason = F.when(F.col("is_header"), F.lit(None).cast("string"))
    for code, broken in rules:
        reason = reason.when(broken, F.lit(code))
    return reason


def _fingerprint() -> Column:
    """a fingerprint of what the event says; it tells a true repeat from a reused event_id."""
    parts = [F.coalesce(F.col(name).cast("string"), F.lit("")) for name in FINGERPRINT_COLUMNS]
    return F.sha2(F.concat_ws("|", *parts), 256)


def clean_lines(lines: DataFrame, late_after_minutes: int) -> DataFrame:
    """parse and clean feed lines; needs the columns raw_line, file_name and landed_at."""
    fields = F.from_csv(F.col("raw_line"), FEED_SCHEMA_DDL, {"mode": "PERMISSIVE"})
    parsed = lines.withColumn("f", fields)
    cleaned = parsed.select(
        "file_name",
        "landed_at",
        "raw_line",
        F.col("f.event_id").eqNullSafe("event_id").alias("is_header"),
        _blank_to_null(F.col("f.event_id")).alias("event_id"),
        parse_event_time(F.col("f.event_time")).alias("event_time"),
        _lookup(EVENT_TYPE_SPELLINGS, F.col("f.event_type")).alias("event_type"),
        _lookup(CATEGORY_SPELLINGS, F.col("f.category")).alias("category"),
        _blank_to_null(F.col("f.session_id")).alias("session_id"),
        _blank_to_null(F.col("f.customer_id")).alias("customer_id"),
        F.trim(F.col("f.product_id")).try_cast("int").alias("product_id"),
        F.trim(F.col("f.quantity")).try_cast("int").alias("quantity"),
        parse_price(F.col("f.unit_price"), F.col("f.currency")).alias("unit_price"),
        _blank_to_null(F.col("f.device")).alias("device"),
        # "Accra, Greater Accra" is the same city as "Accra"
        _blank_to_null(F.split(F.col("f.city"), ",")[0]).alias("city"),
        _blank_to_null(F.col("f.ab_variant")).alias("ab_variant"),
    )
    lateness = F.unix_seconds(F.col("landed_at")) - F.unix_seconds(F.col("event_time"))
    return cleaned.select(
        "*",
        _reason().alias("reason"),
        (lateness > late_after_minutes * 60).alias("is_late"),
        _fingerprint().alias("row_hash"),
    )


def as_text(rows: DataFrame, columns: tuple[str, ...]) -> DataFrame:
    """pick the columns in order and turn each into text that postgresql reads back exactly."""
    types = dict(rows.dtypes)
    picked = [
        F.date_format(F.col(name), TIMESTAMP_LAYOUT).alias(name)
        if types[name] == "timestamp"
        else F.col(name).cast("string").alias(name)
        for name in columns
    ]
    return rows.select(*picked)
