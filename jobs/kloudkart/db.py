"""Connections to PostgreSQL, using only the PG* environment variables."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

import psycopg

if TYPE_CHECKING:
    from psycopg.rows import TupleRow

SQL_DIR = Path(__file__).resolve().parent.parent / "sql"

# Every job's connections carry this name, so PostgreSQL's activity view can tell them apart
APPLICATION_NAME = "kloudkart"


def connect() -> psycopg.Connection[TupleRow]:
    """Open a connection; psycopg reads PGHOST, PGUSER, PGPASSWORD and the rest by itself.

    No password and no connection string is ever written or printed by this code.

    Returns:
        An open connection; use it in a with block so it commits and closes.
    """
    return psycopg.connect(application_name=APPLICATION_NAME)


def create_tables() -> None:
    """Create every table and view, file by file in name order; safe on every start.

    The *_queries.sql files are ready-made queries for people, not schema, so they are skipped.
    """
    with connect() as conn:
        for path in sorted(SQL_DIR.glob("*.sql")):
            if not path.name.endswith("_queries.sql"):
                conn.execute(path.read_bytes())
