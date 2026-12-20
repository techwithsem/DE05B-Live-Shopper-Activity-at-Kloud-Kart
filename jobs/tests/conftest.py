"""shared test setup: spark and database tests only run inside the lab's spark container.

on the host:       .venv/Scripts/python.exe -m pytest
in the container:  docker compose exec spark python3 -m pytest /opt/kloudkart/jobs/tests
"""

from __future__ import annotations

import secrets
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from kloudkart.db import connect, create_tables
from kloudkart.session import start_spark

if TYPE_CHECKING:
    from collections.abc import Iterator

    from pyspark.sql import SparkSession

IN_CONTAINER = Path("/opt/spark/bin/spark-submit").exists()


def pytest_configure(config: pytest.Config) -> None:
    """register the marker for tests that need the container."""
    config.addinivalue_line("markers", "container: needs spark and postgresql")


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """skip container tests on the host, where there is no spark or database to use."""
    skip = pytest.mark.skip(reason="runs inside the spark container")
    for item in items:
        if "container" in item.keywords and not IN_CONTAINER:
            item.add_marker(skip)


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """one small local spark session in utc, shared by every spark test."""
    return start_spark("kloudkart-tests")


@pytest.fixture
def test_schema(monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
    """a fresh, empty postgresql schema for one test, dropped afterwards.

    PGOPTIONS points every new connection at it, so the job's own code is tested unchanged
    and the live tables are never touched.

    Yields:
        the name of the schema.
    """
    name = f"test_{secrets.token_hex(4)}"
    with connect() as conn:
        conn.execute(f"CREATE SCHEMA {name}".encode())
    monkeypatch.setenv("PGOPTIONS", f"-c search_path={name}")
    create_tables()
    yield name
    monkeypatch.delenv("PGOPTIONS")
    with connect() as conn:
        conn.execute(f"DROP SCHEMA {name} CASCADE".encode())
