"""Time one file from landing to queryable, with a stopwatch that does not trust the job.

It drops a header-only file into the landing folder and polls PostgreSQL until the file
shows up in processed_files. A header-only file goes through the same steps as a real one
but adds no event, so Nana's numbers are never touched. Run it in the container:
    docker compose exec spark python3 /opt/kloudkart/jobs/canary.py
"""

from __future__ import annotations

import sys
import time
from datetime import datetime, timezone
from typing import TYPE_CHECKING

from kloudkart.db import connect
from kloudkart.schema import FEED_COLUMNS
from kloudkart.settings import load_settings

if TYPE_CHECKING:
    from pathlib import Path

GIVE_UP_SECONDS = 120
POLL_SECONDS = 0.5

FILE_SEEN = """
SELECT 1 FROM processed_files WHERE stream_name = %(stream)s AND file_name = %(file)s
"""


def drop_canary(landing_dir: Path) -> str:
    """Write the canary under a hidden name, then rename it, as the web team does."""
    name = f"canary_{datetime.now(timezone.utc):%Y%m%dT%H%M%S%f}.csv"
    hidden = landing_dir / f".{name}.partial"
    hidden.write_text(",".join(FEED_COLUMNS) + "\n", encoding="utf-8")
    hidden.rename(landing_dir / name)
    return name


def wait_until_queryable(stream: str, name: str) -> float | None:
    """Seconds until the file is in the tables, or None after two minutes."""
    started = time.monotonic()
    with connect() as conn:
        while time.monotonic() - started < GIVE_UP_SECONDS:
            if conn.execute(FILE_SEEN, {"stream": stream, "file": name}).fetchone():
                return time.monotonic() - started
            # End the read so the next poll sees newly committed rows
            conn.rollback()
            time.sleep(POLL_SECONDS)
    return None


def main() -> int:
    """Drop one canary and report how long it took to become queryable."""
    settings = load_settings()
    name = drop_canary(settings.landing_dir)
    seconds = wait_until_queryable(settings.stream_name, name)
    if seconds is None:
        sys.stdout.write(f"{name}: not queryable after {GIVE_UP_SECONDS} s\n")
        return 1
    sys.stdout.write(f"{name}: queryable after {seconds:.1f} s\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
