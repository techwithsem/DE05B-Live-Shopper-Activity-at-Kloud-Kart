"""the three-sink table from reading chapter 17.1, with this feed's own numbers.

it loads the same real feed files three ways into a scratch schema, then loads them again
under new file names (a re-upload), and prints the raw-event and scoreboard totals:
- plain append: every arriving row is stored and counted;
- key on the raw table only: the key stops repeated events, but the scoreboard still adds
  every row that arrived;
- key plus scoreboard from returning: this project's design (sink.write_batch).
the live tables are never touched; the scratch schema is dropped at the end. run it in the
container with a folder of feed files and how many to use:
    docker compose exec spark python3 /opt/kloudkart/jobs/three_sinks.py <folder> 100
"""

from __future__ import annotations

import os
import secrets
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING

from psycopg import sql

from kloudkart.clean_rows import clean_line
from kloudkart.db import connect, create_tables
from kloudkart.settings import load_settings
from kloudkart.sink import STAGE_COLUMN_NAMES, write_batch

if TYPE_CHECKING:
    from kloudkart.sink import Row

STREAM = "three_sinks"
EVENT_ID = STAGE_COLUMN_NAMES.index("event_id")
ROW_HASH = STAGE_COLUMN_NAMES.index("row_hash")
IS_HEADER = STAGE_COLUMN_NAMES.index("is_header")
REASON = STAGE_COLUMN_NAMES.index("reason")

NAIVE_TABLES = """
CREATE TABLE append_events (event_id text, row_hash text);
CREATE TABLE keyed_events (event_id text, row_hash text, PRIMARY KEY (event_id, row_hash));
"""
APPEND = "INSERT INTO append_events VALUES (%s, %s)"
KEYED = "INSERT INTO keyed_events VALUES (%s, %s) ON CONFLICT DO NOTHING"
OUR_SCOREBOARD = "SELECT sum(view_count + cart_add_count + purchase_count) FROM scoreboard_v3"


def file_rows(path: Path, name: str, late_after_minutes: int) -> list[Row]:
    """every line of one feed file as a stage row, under the file name given."""
    landed = datetime.fromtimestamp(path.stat().st_mtime, tz=timezone.utc)
    lines = path.read_text(encoding="utf-8").splitlines()
    return [clean_line(line, name, landed, late_after_minutes) for line in lines]


def good_keys(rows: list[Row]) -> list[tuple[str | None, str | None]]:
    """the (event_id, row_hash) of every row a naive sink would count: not header, not rejected."""
    return [
        (row[EVENT_ID], row[ROW_HASH])
        for row in rows
        if row[IS_HEADER] == "false" and row[REASON] is None
    ]


def load(batches: list[list[Row]], first_batch: int, naive_counts: list[int]) -> None:
    """send each file to all three sinks; naive_counts gathers the two naive scoreboards."""
    for offset, rows in enumerate(batches):
        keys = good_keys(rows)
        with connect() as conn, conn.cursor() as cur:
            cur.executemany(APPEND, keys)
            cur.executemany(KEYED, keys)
        # both naive scoreboards add every row that arrived; that is their whole mistake
        naive_counts[0] += len(keys)
        naive_counts[1] += len(keys)
        write_batch(rows, first_batch + offset, STREAM)


def totals(naive_counts: list[int]) -> list[tuple[str, int, int]]:
    """raw rows and scoreboard total for each sink, as (sink, raw, scoreboard)."""
    with connect() as conn:
        counts = [
            conn.execute(
                sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(table))
            ).fetchone()
            for table in ("append_events", "keyed_events", "events")
        ]
        ours = conn.execute(OUR_SCOREBOARD).fetchone()
    raw = [int(row[0]) if row else 0 for row in counts]
    scoreboard = int(ours[0]) if ours and ours[0] is not None else 0
    return [
        ("plain append", raw[0], naive_counts[0]),
        ("key on the raw table only", raw[1], naive_counts[1]),
        ("key + scoreboard from returning", raw[2], scoreboard),
    ]


def table(
    after_load: list[tuple[str, int, int]], after_reupload: list[tuple[str, int, int]]
) -> str:
    """the result as a markdown table."""
    header = (
        "| Sink | Raw after load | Scoreboard after load | Raw after re-upload | "
        "Scoreboard after re-upload |"
    )
    lines = [
        header,
        "|---|---|---|---|---|",
    ]
    for (name, raw, board), (_, raw_again, board_again) in zip(
        after_load, after_reupload, strict=True
    ):
        lines.append(f"| {name} | {raw:,} | {board:,} | {raw_again:,} | {board_again:,} |")
    return "\n".join(lines) + "\n"


def run(folder: Path, count: int) -> str:
    """load the files, re-upload them under new names, and return the table."""
    late = load_settings().late_after_minutes
    paths = sorted(folder.glob("events_*.csv"))[:count]
    if not paths:
        msg = f"no events_*.csv files in {folder}"
        raise FileNotFoundError(msg)
    first = [file_rows(path, path.name, late) for path in paths]
    again = [file_rows(path, f"reupload_{path.name}", late) for path in paths]
    naive_counts = [0, 0]
    load(first, 0, naive_counts)
    after_load = totals(naive_counts)
    load(again, len(paths), naive_counts)
    return f"{len(paths)} files, loaded then re-uploaded\n\n" + table(
        after_load, totals(naive_counts)
    )


def main(argv: list[str]) -> int:
    """run the comparison in a scratch schema that is dropped afterwards."""
    if len(argv) != 2 or not argv[1].isdigit():  # noqa: PLR2004 - a folder and a count
        sys.stderr.write("usage: three_sinks.py <folder of feed files> <how many files>\n")
        return 2
    schema = f"three_sinks_{secrets.token_hex(4)}"
    with connect() as conn:
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
    # every connection from here on uses the scratch schema, so the live tables are untouched
    os.environ["PGOPTIONS"] = f"-c search_path={schema}"
    try:
        create_tables()
        with connect() as conn:
            conn.execute(NAIVE_TABLES)
        sys.stdout.write(run(Path(argv[0]), int(argv[1])))
    finally:
        del os.environ["PGOPTIONS"]
        with connect() as conn:
            conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
