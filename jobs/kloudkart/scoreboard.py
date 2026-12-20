"""nana's scoreboard rule, written once.

the live job adds each batch's new events with it, rebuild_scoreboard.py recounts a whole
table with it, and reconcile.py checks the scoreboard against it. a change to how the
scoreboard counts (drill 2) is made here and in the table's sql, and nowhere else.
"""

from __future__ import annotations

from psycopg import sql

DEFAULT_TABLE = "scoreboard"

# how a set of events becomes scoreboard rows: one row per minute of event time and category.
# the minute is cut in utc, so it never depends on a server's time zone.
COUNTS = """
SELECT
    date_trunc('minute', event_time, 'UTC') AS event_minute,
    category,
    count(*) FILTER (WHERE event_type = 'view') AS view_count,
    count(*) FILTER (WHERE event_type = 'add_to_cart') AS cart_add_count,
    count(*) FILTER (WHERE event_type = 'purchase') AS purchase_count
FROM {events}
GROUP BY 1, 2
"""
KEY = ("event_minute", "category")
MEASURES = ("view_count", "cart_add_count", "purchase_count")

# the events of the batch being written that were new to the events table
NEW_IN_BATCH = sql.SQL("(SELECT * FROM stage WHERE outcome = 'written') AS new_events")
ALL_EVENTS = sql.Identifier("events")


def _names(names: tuple[str, ...], prefix: str = "") -> sql.Composed:
    """a comma-separated list of quoted column names, each with an optional table prefix."""
    return sql.SQL(", ").join(sql.SQL(prefix) + sql.Identifier(name) for name in names)


def counts(events: sql.Composable) -> sql.Composed:
    """the scoreboard rows for a set of events."""
    return sql.SQL(COUNTS).format(events=events)


def add_new_events(table: str) -> sql.Composed:
    """move the scoreboard by the batch's new events only, never by everything that arrived."""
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
    """fill an emptied scoreboard from every stored event."""
    return sql.SQL("INSERT INTO {table} ({columns}) {rows}").format(
        table=sql.Identifier(table), columns=_names(KEY + MEASURES), rows=counts(ALL_EVENTS)
    )


def differences(table: str) -> sql.Composed:
    """every scoreboard cell that differs from a fresh count of the events table."""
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
    """the sum of every measure in a scoreboard table, for a before-and-after check."""
    sums = sql.SQL(", ").join(
        sql.SQL("coalesce(sum({name}), 0)").format(name=sql.Identifier(name)) for name in MEASURES
    )
    return sql.SQL("SELECT {sums} FROM {table}").format(sums=sums, table=sql.Identifier(table))
