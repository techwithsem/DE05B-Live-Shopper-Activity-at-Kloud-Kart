"""recount a scoreboard table from the events table, in one transaction (drill 2).

it empties the table and fills it again from every stored event, with the same rule the
live job uses. batches are held off while it runs, so the result is exact, and it checks
itself against a fresh count before it commits. run it in the container:
    docker compose exec spark python3 /opt/kloudkart/jobs/rebuild_scoreboard.py
it rebuilds the table SCOREBOARD_TABLE names, the live table (scoreboard.DEFAULT_TABLE) by
default; for another table, add -e SCOREBOARD_TABLE=<name> after "exec".
"""

from __future__ import annotations

import sys

from psycopg import sql

from kloudkart.db import connect, create_tables
from kloudkart.scoreboard import MEASURES, differences, refill, totals
from kloudkart.settings import load_settings

# readers carry on, but no batch can add events until the rebuild commits
HOLD_WRITERS = "LOCK TABLE events IN SHARE MODE"


def rebuild(table: str) -> tuple[int, tuple[int, ...]]:
    """empty the table and refill it from events; return its row count and measure totals."""
    with connect() as conn:
        conn.execute(HOLD_WRITERS)
        conn.execute(sql.SQL("DELETE FROM {}").format(sql.Identifier(table)))
        rows = conn.execute(refill(table)).rowcount
        changed = conn.execute(differences(table)).fetchall()
        if changed:
            # stop loudly: leaving the block with an error rolls the whole rebuild back
            msg = f"{table}: {len(changed)} cell(s) still differ from events after the rebuild"
            raise RuntimeError(msg)
        sums = conn.execute(totals(table)).fetchone()
    if sums is None:
        msg = f"{table}: the totals query returned nothing"
        raise RuntimeError(msg)
    return rows, tuple(int(value) for value in sums)


def main() -> int:
    """rebuild the scoreboard table named by SCOREBOARD_TABLE and print what it holds."""
    table = load_settings().scoreboard_table
    create_tables()
    rows, sums = rebuild(table)
    measures = ", ".join(f"{name} {value}" for name, value in zip(MEASURES, sums, strict=True))
    sys.stdout.write(f"rebuilt {table} from events: {rows} rows; {measures}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
