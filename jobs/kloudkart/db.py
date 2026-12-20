"""connections to postgresql, using only the PG* environment variables."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

import psycopg

if TYPE_CHECKING:
    from psycopg.rows import TupleRow

SQL_DIR = Path(__file__).resolve().parent.parent / "sql"

# every job's connections carry this name, so postgresql's activity view can tell them apart
APPLICATION_NAME = "kloudkart"


def connect() -> psycopg.Connection[TupleRow]:
    """open a connection; psycopg reads PGHOST, PGUSER, PGPASSWORD and the rest by itself.

    no password and no connection string is ever written or printed by this code.

    Returns:
        an open connection; use it in a with block so it commits and closes.
    """
    return psycopg.connect(application_name=APPLICATION_NAME)


def create_tables() -> None:
    """create every table and view, file by file in name order; safe on every start.

    the *_queries.sql files are ready-made queries for people, not schema, so they are skipped.
    """
    with connect() as conn:
        for path in sorted(SQL_DIR.glob("*.sql")):
            if not path.name.endswith("_queries.sql"):
                conn.execute(path.read_bytes())
