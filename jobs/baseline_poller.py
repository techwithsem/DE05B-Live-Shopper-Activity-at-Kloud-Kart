"""the simpler design, actually run: a plain python loop with no spark (adr 01).

every few seconds it lists the landing folder, reads the new files with the csv module,
cleans them with the same rules, and writes them with the same sql as the spark job, one
transaction per round. the files it has done are recorded in processed_files in that same
transaction, so a restart simply carries on: there is no checkpoint folder to lose.
run it in its own container, with its own stream name:
    docker compose run --rm --no-deps -e STREAM_NAME=poller_v1 spark `
        python3 /opt/kloudkart/jobs/baseline_poller.py
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from time import monotonic, sleep
from typing import TYPE_CHECKING

from kloudkart.clean_rows import clean_line
from kloudkart.db import connect, create_tables
from kloudkart.schema import FILE_PATTERNS
from kloudkart.settings import Settings, load_settings
from kloudkart.sink import Row, write_batch

if TYPE_CHECKING:
    from pathlib import Path

LOG = logging.getLogger("baseline_poller")

DONE_FILES = "SELECT file_name FROM processed_files WHERE stream_name = %(stream)s"
NEXT_BATCH = """
SELECT coalesce(max(batch_id), -1) + 1 FROM processed_batches WHERE stream_name = %(stream)s
"""


def database_state(stream: str) -> tuple[set[str], int]:
    """the files this stream has already written, and the next batch number."""
    with connect() as conn:
        done = {str(row[0]) for row in conn.execute(DONE_FILES, {"stream": stream})}
        row = conn.execute(NEXT_BATCH, {"stream": stream}).fetchone()
    return done, int(row[0]) if row else 0


def landed_files(landing_dir: Path) -> list[Path]:
    """feed files sitting in the landing folder, oldest landing first."""
    paths = [path for pattern in FILE_PATTERNS for path in landing_dir.glob(pattern)]
    return sorted(paths, key=lambda path: (path.stat().st_mtime, path.name))


def archive(paths: list[Path], archive_dir: Path) -> None:
    """move finished files out of the folder, never delete them: the feed is evidence."""
    archive_dir.mkdir(parents=True, exist_ok=True)
    for path in paths:
        path.rename(archive_dir / path.name)


def read_rows(paths: list[Path], late_after_minutes: int) -> list[Row]:
    """every line of the given files, cleaned into stage rows."""
    rows: list[Row] = []
    for path in paths:
        landed = datetime.fromtimestamp(path.stat().st_mtime, tz=timezone.utc)
        lines = path.read_text(encoding="utf-8").splitlines()
        rows.extend(clean_line(line, path.name, landed, late_after_minutes) for line in lines)
    return rows


def run_once(settings: Settings) -> int:
    """process one round of new files; return how many files it wrote."""
    done, batch_id = database_state(settings.stream_name)
    files = landed_files(settings.landing_dir)
    # files written in an earlier round, perhaps just before a crash, only need moving
    archive([path for path in files if path.name in done], settings.archive_dir)
    new = [path for path in files if path.name not in done][: settings.max_files_per_trigger]
    if new:
        rows = read_rows(new, settings.late_after_minutes)
        write_batch(rows, batch_id, settings.stream_name, settings.scoreboard_table)
        archive(new, settings.archive_dir)
    return len(new)


def main() -> None:
    """create the tables, then poll until stopped."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    settings = load_settings()
    create_tables()
    LOG.info("poller %s watching %s", settings.stream_name, settings.landing_dir)
    while True:
        started = monotonic()
        written = run_once(settings)
        # a full round means more files may be waiting, so go again without resting
        if written < settings.max_files_per_trigger:
            sleep(max(0.0, settings.trigger_seconds - (monotonic() - started)))


if __name__ == "__main__":
    main()
