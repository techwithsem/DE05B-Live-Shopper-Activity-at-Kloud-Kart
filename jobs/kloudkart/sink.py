"""Write one micro-batch to PostgreSQL, so that applying it twice changes nothing.

Two protections work together (reading chapter 17.1):
- The batch claim stops a batch that Spark replays after a crash from being applied twice;
- The event key, event_id plus a fingerprint of the content, stops the same events
  arriving in new files (a re-upload) from being added twice. event_id alone is not
  enough: a later generator run reuses old ids for different events (data findings).
The scoreboard only ever moves by the events that were really new.
Everything below happens in one transaction: either all of a batch lands, or none of it.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence
from typing import TYPE_CHECKING

from psycopg import sql

from kloudkart.db import connect
from kloudkart.scoreboard import DEFAULT_TABLE, add_new_events

if TYPE_CHECKING:
    from psycopg import Cursor
    from psycopg.rows import TupleRow

LOG = logging.getLogger(__name__)

# The columns Spark hands over, in this order, with their types in the stage table
STAGE_COLUMNS = (
    ("file_name", "text NOT NULL"),
    ("landed_at", "timestamptz NOT NULL"),
    ("raw_line", "text NOT NULL"),
    ("is_header", "boolean NOT NULL"),
    ("reason", "text"),
    ("event_id", "text"),
    ("event_time", "timestamptz"),
    ("event_type", "text"),
    ("category", "text"),
    ("session_id", "text"),
    ("customer_id", "text"),
    ("product_id", "integer"),
    ("quantity", "integer"),
    ("unit_price", "numeric(12, 2)"),
    ("device", "text"),
    ("city", "text"),
    ("ab_variant", "text"),
    ("is_late", "boolean"),
    ("row_hash", "text"),
)
STAGE_COLUMN_NAMES = tuple(name for name, _ in STAGE_COLUMNS)

Row = Sequence[str | None]
# A topic batch's end in one partition: (topic, partition, next offset to read)
Position = tuple[str, int, int]

CLAIM_BATCH = """
INSERT INTO processed_batches (stream_name, batch_id, line_count)
VALUES (%(stream)s, %(batch)s, %(lines)s)
ON CONFLICT (stream_name, batch_id) DO NOTHING
RETURNING batch_id
"""

# Each row of the stage table ends with one outcome: header, written, duplicate or quarantined
MARK_REJECTED = """
UPDATE stage
SET outcome = CASE WHEN is_header THEN 'header' ELSE 'quarantined' END
WHERE is_header OR reason IS NOT NULL
"""

# Within the batch, the first copy of each event goes forward; exact copies wait
MARK_REPEATS = """
UPDATE stage SET outcome = 'repeat'
WHERE outcome IS NULL
  AND stage_id NOT IN (
      SELECT DISTINCT ON (event_id, row_hash) stage_id
      FROM stage
      WHERE outcome IS NULL
      ORDER BY event_id, row_hash, stage_id
  )
"""

# A re-sent copy repeats the content of another row in its own file, under an id already
# used for other content (data findings). In each such group one row is kept: the one
# already stored if there is one, else one with a fresh id, else the first; the rest are
# quarantined. A new event that only reuses an old id has content of its own, so it is kept.
MARK_RESENT = """
WITH candidates AS (
    SELECT
        s.stage_id,
        s.file_name,
        s.row_hash,
        EXISTS (
            SELECT 1 FROM events AS e
            WHERE e.event_id = s.event_id AND e.row_hash = s.row_hash
        ) AS stored,
        EXISTS (
            SELECT 1 FROM events AS e
            WHERE e.event_id = s.event_id AND e.row_hash <> s.row_hash
        )
        OR EXISTS (
            SELECT 1 FROM stage AS o
            WHERE
                o.outcome IS NULL AND o.event_id = s.event_id AND o.row_hash <> s.row_hash
                AND (o.landed_at, o.file_name, o.stage_id) < (s.landed_at, s.file_name, s.stage_id)
        ) AS id_used_before
    FROM stage AS s
    WHERE s.outcome IS NULL
),
copy_groups AS (
    SELECT file_name, row_hash
    FROM candidates
    GROUP BY file_name, row_hash
    HAVING count(*) > 1 AND bool_or(id_used_before)
),
members AS (
    SELECT c.* FROM candidates AS c INNER JOIN copy_groups AS g USING (file_name, row_hash)
),
keepers AS (
    SELECT DISTINCT ON (file_name, row_hash) stage_id
    FROM members
    ORDER BY file_name, row_hash, stored DESC, id_used_before, stage_id
)
UPDATE stage
SET outcome = 'quarantined', reason = 'resent_copy'
FROM members
WHERE stage.stage_id = members.stage_id AND members.stage_id NOT IN (SELECT stage_id FROM keepers)
"""

# An exact copy waiting behind a row that was just quarantined as a re-sent copy is that
# same re-sent copy, so it gets the same outcome (found live in batch 456, data findings)
MARK_COPIES_OF_RESENT = """
UPDATE stage
SET outcome = 'quarantined', reason = 'resent_copy'
WHERE
    outcome = 'repeat'
    AND EXISTS (
        SELECT 1 FROM stage AS q
        WHERE
            q.reason = 'resent_copy'
            AND q.event_id = stage.event_id
            AND q.row_hash = stage.row_hash
    )
"""

# The key decides: only events PostgreSQL has never seen come back from returning
INSERT_EVENTS = """
WITH new_events AS (
    INSERT INTO events (
        event_id, event_time, event_type, category, session_id, customer_id, product_id,
        quantity, unit_price, device, city, ab_variant, is_late, row_hash, source_file,
        landed_at, stream_name, batch_id
    )
    SELECT
        event_id, event_time, event_type, category, session_id, customer_id, product_id,
        quantity, unit_price, device, city, ab_variant, is_late, row_hash, file_name,
        landed_at, %(stream)s, %(batch)s
    FROM stage
    WHERE outcome IS NULL
    ON CONFLICT (event_id, row_hash) DO NOTHING
    RETURNING event_id, row_hash
)
UPDATE stage SET outcome = 'written'
FROM new_events
WHERE
    stage.event_id = new_events.event_id
    AND stage.row_hash = new_events.row_hash
    AND stage.outcome IS NULL
"""

# Whatever is left is already stored under the same key: a true duplicate
MARK_DUPLICATES = """
UPDATE stage
SET outcome = 'duplicate'
FROM events
WHERE
    stage.event_id = events.event_id
    AND stage.row_hash = events.row_hash
    AND (stage.outcome IS NULL OR stage.outcome = 'repeat')
"""

COUNT_UNSORTED = """
SELECT count(*) FROM stage WHERE outcome IS NULL OR outcome = 'repeat'
"""

KEEP_QUARANTINE = """
INSERT INTO quarantine (reason, raw_line, source_file, landed_at, event_id, stream_name, batch_id)
SELECT reason, raw_line, file_name, landed_at, event_id, %(stream)s, %(batch)s
FROM stage
WHERE outcome = 'quarantined'
"""

# clock_timestamp() is read just before the commit, when the rows become queryable.
# A file name met again adds to its row instead of failing the batch: on a topic one batch
# of the feed can be split over two micro-batches, and a re-upload re-sends the same batch
# names. A file read twice still cannot hide, because the reconciliation compares these
# totals with the lines at the source.
RECORD_FILES = """
INSERT INTO processed_files (
    stream_name, file_name, batch_id, landed_at, committed_at,
    line_count, header_count, written_count, duplicate_count, quarantined_count
)
SELECT
    %(stream)s,
    file_name,
    %(batch)s,
    min(landed_at),
    clock_timestamp(),
    count(*),
    count(*) FILTER (WHERE outcome = 'header'),
    count(*) FILTER (WHERE outcome = 'written'),
    count(*) FILTER (WHERE outcome = 'duplicate'),
    count(*) FILTER (WHERE outcome = 'quarantined')
FROM stage
GROUP BY file_name
ON CONFLICT (stream_name, file_name) DO UPDATE SET
    batch_id = excluded.batch_id,
    landed_at = least(processed_files.landed_at, excluded.landed_at),
    committed_at = excluded.committed_at,
    line_count = processed_files.line_count + excluded.line_count,
    header_count = processed_files.header_count + excluded.header_count,
    written_count = processed_files.written_count + excluded.written_count,
    duplicate_count = processed_files.duplicate_count + excluded.duplicate_count,
    quarantined_count = processed_files.quarantined_count + excluded.quarantined_count
"""

# Where a topic stream has read up to, moved in the batch's own transaction, so the
# recorded position is never ahead of, or behind, what the tables hold. greatest() keeps
# it from moving back, which a replayed batch could otherwise try.
RECORD_POSITION = """
INSERT INTO topic_offsets (stream_name, topic, topic_partition, next_offset, batch_id)
VALUES (%(stream)s, %(topic)s, %(partition)s, %(offset)s, %(batch)s)
ON CONFLICT (stream_name, topic, topic_partition) DO UPDATE SET
    next_offset = greatest(topic_offsets.next_offset, excluded.next_offset),
    batch_id = excluded.batch_id,
    updated_at = now()
"""

COUNT_OUTCOMES = """
SELECT outcome, count(*) FROM stage GROUP BY outcome ORDER BY outcome
"""


def _column_list() -> sql.Composed:
    """The stage column names, safely quoted, for create table and copy."""
    return sql.SQL(", ").join(sql.Identifier(name) for name in STAGE_COLUMN_NAMES)


def _load_stage(cur: Cursor[TupleRow], rows: Sequence[Row]) -> None:
    """Copy the batch into a temporary table that disappears at commit."""
    columns = sql.SQL(", ").join(
        sql.SQL("{} {}").format(sql.Identifier(name), sql.SQL(kind)) for name, kind in STAGE_COLUMNS
    )
    cur.execute(sql.SQL("CREATE TEMP TABLE stage ({}) ON COMMIT DROP").format(columns))
    with cur.copy(sql.SQL("COPY stage ({}) FROM STDIN").format(_column_list())) as copy:
        for row in rows:
            copy.write_row(row)
    # Numbered after the copy, so stage_id follows the order Spark handed the rows over
    cur.execute(
        "ALTER TABLE stage ADD COLUMN stage_id bigint GENERATED ALWAYS AS IDENTITY, "
        "ADD COLUMN outcome text"
    )
    # The re-sent check looks rows up by id; without this it slows down with the square of
    # the batch size
    cur.execute("CREATE INDEX ON stage (event_id)")
    cur.execute("ANALYZE stage")


def _sort_rows(cur: Cursor[TupleRow], params: dict[str, object]) -> None:
    """Give every staged row exactly one outcome, writing the new events on the way."""
    cur.execute(MARK_REJECTED)
    cur.execute(MARK_REPEATS)
    cur.execute(MARK_RESENT)
    cur.execute(MARK_COPIES_OF_RESENT)
    cur.execute(INSERT_EVENTS, params)
    cur.execute(MARK_DUPLICATES)
    unsorted = cur.execute(COUNT_UNSORTED).fetchone()
    if unsorted is None or unsorted[0] != 0:
        # Stop loudly: the transaction rolls back and Spark retries the batch on restart
        msg = f"batch {params['batch']}: some rows have no outcome ({unsorted})"
        raise RuntimeError(msg)


def write_batch(
    rows: Sequence[Row],
    batch_id: int,
    stream_name: str,
    scoreboard_table: str = DEFAULT_TABLE,
    positions: Sequence[Position] = (),
) -> None:
    """Apply one micro-batch in a single transaction, or skip it if it was applied before.

    Positions is where a topic batch ends in each partition; a folder batch has none.
    """
    if not rows:
        return
    params: dict[str, object] = {"stream": stream_name, "batch": batch_id, "lines": len(rows)}
    with connect() as conn, conn.cursor() as cur:
        if cur.execute(CLAIM_BATCH, params).fetchone() is None:
            LOG.info("%s batch %s was applied before, so it is skipped", stream_name, batch_id)
            return
        _load_stage(cur, rows)
        _sort_rows(cur, params)
        cur.execute(add_new_events(scoreboard_table))
        cur.execute(KEEP_QUARANTINE, params)
        cur.execute(RECORD_FILES, params)
        cur.executemany(
            RECORD_POSITION,
            [
                {**params, "topic": topic, "partition": partition, "offset": offset}
                for topic, partition, offset in positions
            ],
        )
        outcomes = {str(kind): count for kind, count in cur.execute(COUNT_OUTCOMES)}
    LOG.info("%s batch %s: %s lines, %s", stream_name, batch_id, len(rows), outcomes)
