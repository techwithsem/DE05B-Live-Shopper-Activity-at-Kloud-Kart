"""Nana's scoreboard rule, written once.

The live job adds each batch's new events with it, rebuild_scoreboard.py recounts a whole
table with it, and reconcile.py checks the scoreboard against it. A change to how the
scoreboard counts (drill 2) is made here and in the table's SQL, and nowhere else.

History of the rule (docs/evidence/drill2_live.md):
- Scoreboard and scoreboard_v2: per minute and category; views, cart adds, purchases.
- scoreboard_v3, from 20 Dec 2026: per minute, category and device, plus units purchased.
  The older tables keep their old shape and stopped moving at the switch.
"""

from __future__ import annotations

from psycopg import sql

DEFAULT_TABLE = "scoreboard_v3"

# How a set of events becomes scoreboard rows: one row per minute of event time, category
# and device. The minute is cut in UTC, so it never depends on a server's time zone. A
# missing device gets its own row instead of being dropped, because the key cannot be empty.
COUNTS = """
SELECT
    date_trunc('minute', event_time, 'UTC') AS event_minute,
    category,
    coalesce(device, 'unknown') AS device,
    count(*) FILTER (WHERE event_type = 'view') AS view_count,
    count(*) FILTER (WHERE event_type = 'add_to_cart') AS cart_add_count,
    count(*) FILTER (WHERE event_type = 'purchase') AS purchase_count,
    coalesce(sum(quantity) FILTER (WHERE event_type = 'purchase'), 0) AS units_purchased
FROM {events}
GROUP BY 1, 2, 3
"""
KEY = ("event_minute", "category", "device")
MEASURES = ("view_count", "cart_add_count", "purchase_count", "units_purchased")

# The events of the batch being written that were new to the events table
NEW_IN_BATCH = sql.SQL("(SELECT * FROM stage WHERE outcome = 'written') AS new_events")
ALL_EVENTS = sql.Identifier("events")


def _names(names: tuple[str, ...], prefix: str = "") -> sql.Composed:
    """A comma-separated list of quoted column names, each with an optional table prefix."""
    return sql.SQL(", ").join(sql.SQL(prefix) + sql.Identifier(name) for name in names)


def counts(events: sql.Composable) -> sql.Composed:
    """The scoreboard rows for a set of events."""
    return sql.SQL(COUNTS).format(events=events)


def add_new_events(table: str) -> sql.Composed:
    """Move the scoreboard by the batch's new events only, never by everything that arrived."""
    added = sql.SQL(", ").join(
        sql.SQL("{name} = sb.{name} + excluded.{name}").format(name=sql.Identifier(name))
        for name in MEASURES
    )
    return sql.SQL(
        "INSERT INTO {table} AS sb ({columns}) {rows} "
        "ON CONFLICT ({key}) DO UPDATE SET {added}, updated_at = now()"
    ).format(
        table=sql.Identifier(table),
        columns=_names(KEY + MEASURES),
        rows=counts(NEW_IN_BATCH),
        key=_names(KEY),
        added=added,
    )


def refill(table: str) -> sql.Composed:
    """Fill an emptied scoreboard from every stored event."""
    return sql.SQL("INSERT INTO {table} ({columns}) {rows}").format(
        table=sql.Identifier(table), columns=_names(KEY + MEASURES), rows=counts(ALL_EVENTS)
    )


def differences(table: str) -> sql.Composed:
    """Every scoreboard cell that differs from a fresh count of the events table."""
    return sql.SQL(
        "WITH recount AS ({rows}) "
        "SELECT {key} FROM {table} AS s FULL JOIN recount AS r USING ({key}) "
        "WHERE ({ours}) IS DISTINCT FROM ({theirs})"
    ).format(
        rows=counts(ALL_EVENTS),
        key=_names(KEY),
        table=sql.Identifier(table),
        ours=_names(MEASURES, "s."),
        theirs=_names(MEASURES, "r."),
    )


def totals(table: str) -> sql.Composed:
    """The sum of every measure in a scoreboard table, for a before-and-after check."""
    sums = sql.SQL(", ").join(
        sql.SQL("coalesce(sum({name}), 0)").format(name=sql.Identifier(name)) for name in MEASURES
    )
    return sql.SQL("SELECT {sums} FROM {table}").format(sums=sums, table=sql.Identifier(table))
