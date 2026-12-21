"""Landed-to-queryable time per file for one stream: median, 95th percentile and worst.

"landed" is the file's modification time; "queryable" is the moment its batch committed.
Give an optional UTC time window to measure one run only. Run it in the container:
    docker compose exec spark python3 /opt/kloudkart/jobs/latency.py events_v1 <since> <until>
"""

from __future__ import annotations

import sys

from kloudkart.db import connect

LATENCY = """
WITH per_file AS (
    SELECT extract(epoch FROM committed_at - landed_at) AS seconds
    FROM processed_files
    WHERE stream_name = %(stream)s
      AND landed_at >= coalesce(%(since)s::timestamptz, '-infinity')
      AND landed_at < coalesce(%(until)s::timestamptz, 'infinity')
)
SELECT
    count(*),
    round(percentile_cont(0.5) WITHIN GROUP (ORDER BY seconds)::numeric, 1),
    round(percentile_cont(0.95) WITHIN GROUP (ORDER BY seconds)::numeric, 1),
    round(max(seconds)::numeric, 1),
    count(*) FILTER (WHERE seconds > %(target)s)
FROM per_file
"""

TARGET_SECONDS = 30
USAGE = "usage: latency.py <stream name> [since] [until]   (times in iso format, utc)\n"


def describe(stream: str, window: tuple[str, str], row: tuple[object, ...]) -> str:
    """The summary lines for one stream and window."""
    files, median, p95, worst, over = row
    verdict = "held" if over == 0 else "did NOT hold"
    return (
        f"stream {stream}, {files} files, window {window[0]} to {window[1]}\n"
        f"landed to queryable: median {median} s, p95 {p95} s, worst {worst} s\n"
        f"files over {TARGET_SECONDS} s: {over}. the {TARGET_SECONDS} s target {verdict}.\n"
    )


def main(argv: list[str]) -> int:
    """Print the latency summary for a stream, over an optional window."""
    if not 1 <= len(argv) <= 3:  # noqa: PLR2004 - a stream name and up to two times
        sys.stderr.write(USAGE)
        return 2
    stream, since, until = (*argv, None, None)[:3]
    params = {"stream": stream, "since": since, "until": until, "target": TARGET_SECONDS}
    with connect() as conn:
        row = conn.execute(LATENCY, params).fetchone()
    if row is None or row[0] == 0:
        sys.stderr.write("no processed files in that window\n")
        return 1
    sys.stdout.write(describe(str(stream), (since or "start", until or "now"), tuple(row)))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
