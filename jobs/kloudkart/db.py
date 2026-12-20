"""connections to postgresql, using only the PG* environment variables."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

import psycopg

if TYPE_CHECKING:
    from psycopg.rows import TupleRow

SQL_DIR = Path(__file__).resolve().parent.parent / "sql"


def connect() -> psycopg.Connection[TupleRow]:
    """open a connection; psycopg reads PGHOST, PGUSER, PGPASSWORD and the rest by itself.

    no password and no connection string is ever written or printed by this code.
    """
    return psycopg.connect(application_name="kloudkart")


def create_tables() -> None:
    """create every table the job writes; safe to run on every start."""
    with connect() as conn:
        conn.execute((SQL_DIR / "001_tables.sql").read_bytes())
