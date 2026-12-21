"""Check, top to bottom, that every landed line is accounted for and nothing counted twice.

It compares the files on disk (landed and archived) with what the named streams recorded,
and the scoreboard with a fresh count from the events table. It prints "balanced", or every
difference it found, and exits with 1 when anything is off. Run it in the container:
    docker compose exec spark python3 /opt/kloudkart/jobs/reconcile.py --all
--all checks every stream on record. After a switch to a new checkpoint (drill 2) the old
stream read the files before the switch and the new one the files after it, so a check of
one stream alone would report the other's files as missing. Names can also be given:
    reconcile.py events_v2 events_v3
With no argument it checks the job's own stream (STREAM_NAME). Streams that read the topic
(names starting kafka_) are checked against the topic by reconcile_topic.py instead.
"""

from __future__ import annotations

import sys
from typing import TYPE_CHECKING

from kloudkart.db import connect
from kloudkart.schema import FILE_PATTERNS
from kloudkart.scoreboard import differences
from kloudkart.settings import KAFKA_STREAM_PREFIX, Settings, load_settings

if TYPE_CHECKING:
    from pathlib import Path

    import psycopg
    from psycopg.rows import TupleRow

ALL_STREAMS = "SELECT DISTINCT stream_name FROM processed_files ORDER BY stream_name"

# A file can be on record under two streams, and what that means depends on the source.
# A folder file is always read whole: a new checkpoint may read a file the old stream had
# not archived yet (87 files on 20 Dec 2026), so the larger count is the file's. A topic
# batch can be split: a stream started with RESUME_FROM reads only the rest of a batch the
# old stream began, so the counts add up, and a batch read twice shows up as double.
FILE_COUNTS = """
SELECT
    file_name,
    CASE WHEN %(topic)s THEN sum(line_count) ELSE max(line_count) END
FROM processed_files
WHERE stream_name = ANY(%(streams)s)
GROUP BY file_name
"""

# What the stream recorded per file must match what it wrote to the tables
STREAM_TOTALS = """
SELECT
    coalesce(sum(line_count), 0),
    coalesce(sum(header_count), 0),
    coalesce(sum(written_count), 0),
    coalesce(sum(duplicate_count), 0),
    coalesce(sum(quarantined_count), 0),
    (SELECT count(*) FROM events WHERE stream_name = ANY(%(streams)s)),
    (SELECT count(*) FROM quarantine WHERE stream_name = ANY(%(streams)s))
FROM processed_files
WHERE stream_name = ANY(%(streams)s)
"""

QUARANTINE_BY_REASON = """
SELECT reason, count(*) FROM quarantine
WHERE stream_name = ANY(%(streams)s)
GROUP BY reason ORDER BY count(*) DESC
"""


def count_lines(path: Path) -> int:
    """Count lines the way Spark's text reader does: a last line without a newline counts."""
    data = path.read_bytes()
    return data.count(b"\n") + (1 if data and not data.endswith(b"\n") else 0)


def lines_on_disk(landing_dir: Path) -> dict[str, int]:
    """Every feed file under the landing folder, archive included, with its line count."""
    paths = [path for pattern in FILE_PATTERNS for path in landing_dir.rglob(pattern)]
    return {path.name: count_lines(path) for path in paths}


def compare_files(
    on_disk: dict[str, int], recorded: dict[str, int], where: str = "on disk"
) -> list[str]:
    """Files not yet processed, files read before they were complete, and unknown files."""
    problems = []
    waiting = sorted(set(on_disk) - set(recorded))
    if waiting:
        problems.append(f"{len(waiting)} landed file(s) not processed yet, first {waiting[0]}")
    unknown = sorted(set(recorded) - set(on_disk))
    if unknown:
        problems.append(f"{len(unknown)} processed file(s) no longer {where}, first {unknown[0]}")
    problems.extend(
        f"{name}: {on_disk[name]} lines {where}, {recorded[name]} were read"
        for name in sorted(set(on_disk) & set(recorded))
        if on_disk[name] != recorded[name]
    )
    return problems


def compare_totals(totals: tuple[int, ...]) -> tuple[list[str], list[str]]:
    """The line accounting for the stream, and any total that does not match."""
    lines, headers, written, duplicates, quarantined, events, quarantine_rows = totals
    report = [
        f"lines read            {lines}",
        f"  header lines        {headers}",
        f"  events written      {written}",
        f"  duplicates skipped  {duplicates}",
        f"  quarantined         {quarantined}",
    ]
    problems = []
    if lines != headers + written + duplicates + quarantined:
        problems.append("lines read do not add up to header + written + duplicates + quarantined")
    if events != written:
        problems.append(f"events table holds {events} rows from this stream, files say {written}")
    if quarantine_rows != quarantined:
        problems.append(f"quarantine holds {quarantine_rows} rows, files say {quarantined}")
    return report, problems


def chosen_streams(
    conn: psycopg.Connection[TupleRow], argv: list[str], own_stream: str, *, topic: bool = False
) -> list[str]:
    """The streams to check: every one on record with --all, the ones named, or the job's own.

    --all takes the folder streams, or with topic=True the topic streams, never both: each
    kind is counted against its own source.

    Returns:
        The stream names, sorted when they come from --all.
    """
    if argv == ["--all"]:
        names = [str(row[0]) for row in conn.execute(ALL_STREAMS)]
        return [name for name in names if name.startswith(KAFKA_STREAM_PREFIX) == topic]
    return argv or [own_stream]


def reconcile(argv: list[str], settings: Settings, at_source: dict[str, int], where: str) -> int:
    """Compare what the source holds with what the chosen streams recorded, and print it."""
    with connect() as conn:
        topic = settings.source == "kafka"
        streams = chosen_streams(conn, argv, settings.stream_name, topic=topic)
        params = {"streams": streams}
        recorded = {
            str(name): int(count)
            for name, count in conn.execute(FILE_COUNTS, {**params, "topic": topic})
        }
        totals = conn.execute(STREAM_TOTALS, params).fetchone()
        reasons = conn.execute(QUARANTINE_BY_REASON, params).fetchall()
        changed = conn.execute(differences(settings.scoreboard_table)).fetchall()
    if totals is None:
        sys.stderr.write("the totals query returned nothing\n")
        return 1
    report, problems = compare_totals(tuple(int(value) for value in totals))
    report += [f"    {reason:<20}{count}" for reason, count in reasons]
    problems += compare_files(at_source, recorded, where)
    if changed:
        problems.append(
            f"{len(changed)} {settings.scoreboard_table} cell(s) differ from a recount of events"
        )
    sys.stdout.write(
        f"stream {', '.join(streams)}: {len(at_source)} files {where}\n" + "\n".join(report) + "\n"
    )
    sys.stdout.write("balanced\n" if not problems else "NOT balanced:\n- " + "\n- ".join(problems))
    return 1 if problems else 0


def main(argv: list[str]) -> int:
    """Reconcile one or more folder streams against the files on disk."""
    settings = load_settings()
    if settings.source == "kafka":
        sys.stderr.write(
            f"{settings.stream_name} reads the topic: check it with reconcile_topic.py\n"
        )
        return 2
    return reconcile(argv, settings, lines_on_disk(settings.landing_dir), "on disk")


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
