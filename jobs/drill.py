"""Drill 1, unannounced: kill the streaming job in the middle of a batch, at a random moment.

The brief asks for the drills unannounced. With nobody else to run them, this script stands
in for that person. It picks a random moment inside a window and tells nobody, waits there
for the next batch to open its database transaction, and kills the job with sigkill, as a
crash would. The operator finds out the way on-call would, from the freshness alert, and
reads the record only after recovering with the runbook. The record goes to
checkpoints/drills/, beside the checkpoints and never inside one.

Run it detached in the Spark container, where it can see the job's processes, its
checkpoint and the database. This one kills somewhere between 2 and 8 minutes from now:
    docker compose exec -d spark python3 /opt/kloudkart/jobs/drill.py 120 480
It kills nothing if the job is not running, or if no batch writes within 10 minutes of the
chosen moment.
"""

from __future__ import annotations

import os
import secrets
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from kloudkart.checkpoint import last_finished_batch, last_planned_batch
from kloudkart.db import APPLICATION_NAME, connect
from kloudkart.settings import load_settings

USAGE = "usage: drill.py <earliest kill, seconds from now> <latest kill, seconds from now>\n"
PROC = Path("/proc")
JOB_SCRIPT = "stream_events.py"
# The job is one Java process and one Python driver; a shell or a grep naming the script is not
RUNTIMES = frozenset({"java", "python3", "python"})
GIVE_UP_SECONDS = 600
POLL_SECONDS = 0.01
SETTLE_SECONDS = 5

# A transaction gets an id at its first write, and the batch writer's first write is the
# batch claim, so an open write transaction from the job means a batch is being written. The
# freshness alert only reads, so it never matches.
WRITING_NOW = """
SELECT count(*) FROM pg_stat_activity
WHERE
    datname = current_database()
    AND application_name = %(app)s
    AND backend_xid IS NOT NULL
    AND pid <> pg_backend_pid()
"""

BATCH_CLAIMED = """
SELECT count(*) FROM processed_batches WHERE stream_name = %(stream)s AND batch_id = %(batch)s
"""


def utc_now() -> str:
    """The time now in UTC, to the millisecond, the way the evidence logs write it."""
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def kill_window(argv: list[str]) -> tuple[int, int] | None:
    """The earliest and latest kill in seconds from now, or None if the arguments are wrong."""
    if len(argv) != 2 or not all(arg.isdigit() for arg in argv):  # noqa: PLR2004 - two bounds
        return None
    earliest, latest = int(argv[0]), int(argv[1])
    return (earliest, latest) if earliest <= latest else None


def is_the_job(argv: list[str]) -> bool:
    """True for the job's Java process or Python driver; False for anything else, even a grep."""
    return (
        bool(argv)
        and Path(argv[0]).name in RUNTIMES
        and any(Path(arg).name == JOB_SCRIPT for arg in argv[1:])
    )


def command_line(process: Path) -> list[str]:
    """The command line of one process, or an empty list if it ended a moment ago."""
    try:
        raw = (process / "cmdline").read_bytes()
    except (FileNotFoundError, ProcessLookupError):
        # The process ended between listing it and reading it, so it is nobody's job now
        return []
    return raw.decode(errors="replace").split("\0")


def job_processes() -> list[int]:
    """The process ids of the streaming job: its Java process and its Python driver."""
    return sorted(
        int(process.name)
        for process in PROC.iterdir()
        if process.name.isdigit()
        and int(process.name) != os.getpid()
        and is_the_job(command_line(process))
    )


def wait_for_a_write(give_up_seconds: float, app: str = APPLICATION_NAME) -> bool:
    """Poll until a connection named app has a write open; False if none did in time."""
    started = time.monotonic()
    with connect() as conn:
        while time.monotonic() - started < give_up_seconds:
            row = conn.execute(WRITING_NOW, {"app": app}).fetchone()
            # End the read: PostgreSQL takes the activity view's snapshot once per transaction
            conn.rollback()
            if row is not None and int(row[0]) > 0:
                return True
            time.sleep(POLL_SECONDS)
    return False


def kill_one(pid: int) -> bool:
    """Kill one process with SIGKILL, which it cannot catch; False if it had already ended."""
    try:
        os.kill(pid, signal.SIGKILL)
    except ProcessLookupError:
        # It ended on its own a moment ago, so there is nothing left to kill
        return False
    return True


def batch_claimed(stream: str, batch_id: int) -> bool:
    """True when the database holds a committed claim for the batch."""
    with connect() as conn:
        row = conn.execute(BATCH_CLAIMED, {"stream": stream, "batch": batch_id}).fetchone()
    return row is not None and int(row[0]) > 0


def kill_mid_batch() -> list[str]:
    """Kill the job while it writes a batch, then check what was left; the record of it."""
    settings = load_settings()
    pids = job_processes()
    planned = last_planned_batch(settings.checkpoint_path)
    finished = last_finished_batch(settings.checkpoint_path)
    killed = [pid for pid in pids if kill_one(pid)]
    record = [
        f"killed          {utc_now()} with sigkill, process ids {killed}",
        f"checkpoint then batch {planned} planned, batch {finished} the last finished",
    ]
    time.sleep(SETTLE_SECONDS)
    claimed = batch_claimed(settings.stream_name, planned)
    return [
        *record,
        f"{SETTLE_SECONDS} s later     job processes left: {job_processes() or 'none'}",
        f"batch {planned} claim committed in the database: {'yes' if claimed else 'no'}",
    ]


def run_drill(earliest: int, latest: int) -> tuple[list[str], bool]:
    """Wait a secret random time, then kill the job in the middle of a batch.

    Returns:
        The lines of the record, and whether the job was killed.
    """
    delay = secrets.SystemRandom().uniform(earliest, latest)
    record = [
        f"drill started   {utc_now()}",
        f"kill window     {earliest} to {latest} s from the start, chosen {delay:.1f} s",
    ]
    time.sleep(delay)
    record.append(f"moment reached  {utc_now()}, waiting for a batch to start writing")
    if not wait_for_a_write(GIVE_UP_SECONDS):
        record.append(f"no batch wrote within {GIVE_UP_SECONDS} s, so nothing was killed")
        return record, False
    return record + kill_mid_batch(), True


def keep_record(lines: list[str]) -> Path:
    """Write the record beside the checkpoints, to be read after the recovery.

    Returns:
        The path of the record.
    """
    folder = load_settings().checkpoint_dir / "drills"
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"drill_{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}.log"
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def main(argv: list[str]) -> int:
    """Run the drill and keep its record; exit with 1 when nothing was killed."""
    window = kill_window(argv)
    if window is None:
        sys.stderr.write(USAGE)
        return 2
    if not job_processes():
        sys.stderr.write("the streaming job is not running, so there is nothing to kill\n")
        return 1
    record, killed = run_drill(*window)
    keep_record(record)
    return 0 if killed else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
