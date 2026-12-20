"""check, top to bottom, that every landed line is accounted for and nothing counted twice.

it compares the files on disk (landed and archived) with what one stream recorded, and the
scoreboard with a fresh count from the events table. it prints "balanced", or every
difference it found, and exits with 1 when anything is off. run it in the container:
    docker compose exec spark python3 /opt/kloudkart/jobs/reconcile.py events_v1
"""

from __future__ import annotations

import sys
from typing import TYPE_CHECKING

from kloudkart.db import connect
from kloudkart.schema import FILE_PATTERNS
from kloudkart.settings import load_settings

if TYPE_CHECKING:
    from pathlib import Path

FILE_COUNTS = """
SELECT file_name, line_count FROM processed_files WHERE stream_name = %(stream)s
"""

# what the stream recorded per file must match what it wrote to the tables
STREAM_TOTALS = """
SELECT
    coalesce(sum(line_count), 0),
    coalesce(sum(header_count), 0),
    coalesce(sum(written_count), 0),
    coalesce(sum(duplicate_count), 0),
    coalesce(sum(quarantined_count), 0),
    (SELECT count(*) FROM events WHERE stream_name = %(stream)s),
    (SELECT count(*) FROM quarantine WHERE stream_name = %(stream)s)
FROM processed_files
WHERE stream_name = %(stream)s
"""

QUARANTINE_BY_REASON = """
SELECT reason, count(*) FROM quarantine
WHERE stream_name = %(stream)s
GROUP BY reason ORDER BY count(*) DESC
"""

# every scoreboard cell against a recount from events; any row returned is a difference
SCOREBOARD_DIFFERENCES = """
WITH recount AS (
    SELECT
        date_trunc('minute', event_time, 'UTC') AS event_minute,
        category,
        count(*) FILTER (WHERE event_type = 'view') AS view_count,
        count(*) FILTER (WHERE event_type = 'add_to_cart') AS cart_add_count,
        count(*) FILTER (WHERE event_type = 'purchase') AS purchase_count
    FROM events
    GROUP BY 1, 2
)
SELECT event_minute, category,
       s.view_count, r.view_count, s.purchase_count, r.purchase_count
FROM scoreboard AS s
FULL JOIN recount AS r USING (event_minute, category)
WHERE (s.view_count, s.cart_add_count, s.purchase_count)
      IS DISTINCT FROM (r.view_count, r.cart_add_count, r.purchase_count)
"""


def count_lines(path: Path) -> int:
    """count lines the way spark's text reader does: a last line without a newline counts."""
    data = path.read_bytes()
    return data.count(b"\n") + (1 if data and not data.endswith(b"\n") else 0)


def lines_on_disk(landing_dir: Path) -> dict[str, int]:
    """every feed file under the landing folder, archive included, with its line count."""
    paths = [path for pattern in FILE_PATTERNS for path in landing_dir.rglob(pattern)]
    return {path.name: count_lines(path) for path in paths}


def compare_files(on_disk: dict[str, int], recorded: dict[str, int]) -> list[str]:
    """files not yet processed, files read before they were complete, and unknown files."""
    problems = []
    waiting = sorted(set(on_disk) - set(recorded))
    if waiting:
        problems.append(f"{len(waiting)} landed file(s) not processed yet, first {waiting[0]}")
    unknown = sorted(set(recorded) - set(on_disk))
    if unknown:
        problems.append(f"{len(unknown)} processed file(s) no longer on disk, first {unknown[0]}")
    problems.extend(
        f"{name}: {on_disk[name]} lines on disk, {recorded[name]} were read"
        for name in sorted(set(on_disk) & set(recorded))
        if on_disk[name] != recorded[name]
    )
    return problems


def compare_totals(totals: tuple[int, ...]) -> tuple[list[str], list[str]]:
    """the line accounting for the stream, and any total that does not match."""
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


def main(argv: list[str]) -> int:
    """reconcile one stream and print the result."""
    stream = argv[0] if argv else load_settings().stream_name
    params = {"stream": stream}
    on_disk = lines_on_disk(load_settings().landing_dir)
    with connect() as conn:
        recorded = {str(name): int(count) for name, count in conn.execute(FILE_COUNTS, params)}
        totals = conn.execute(STREAM_TOTALS, params).fetchone()
        reasons = conn.execute(QUARANTINE_BY_REASON, params).fetchall()
        differences = conn.execute(SCOREBOARD_DIFFERENCES).fetchall()
    if totals is None:
        sys.stderr.write("the totals query returned nothing\n")
        return 1
    report, problems = compare_totals(tuple(int(value) for value in totals))
    report += [f"    {reason:<20}{count}" for reason, count in reasons]
    problems += compare_files(on_disk, recorded)
    if differences:
        problems.append(f"{len(differences)} scoreboard cell(s) differ from a recount of events")
    sys.stdout.write(f"stream {stream}: {len(on_disk)} files on disk\n" + "\n".join(report) + "\n")
    sys.stdout.write("balanced\n" if not problems else "NOT balanced:\n- " + "\n- ".join(problems))
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
