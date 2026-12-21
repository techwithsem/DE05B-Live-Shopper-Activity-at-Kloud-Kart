"""Profile the raw feed as plain text, to find every problem before trusting any of it.

It reads every landed file, archived ones too, with Python's CSV module and prints markdown
tables. Nothing is cleaned and nothing is changed: the files are evidence. It needs no
Spark, so it runs on the host:
    .venv/Scripts/python.exe jobs/explore_feed.py landing > docs/evidence/feed_profile.md
"""

from __future__ import annotations

import csv
import hashlib
import itertools
import re
import statistics
import sys
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from kloudkart.schema import (
    CATEGORY_SPELLINGS,
    EVENT_TYPE_SPELLINGS,
    EXTRA_COLUMN,
    FEED_COLUMNS,
)

COLUMN = {name: index for index, name in enumerate(FEED_COLUMNS)}

# The shapes event_time comes in; anything else is listed as it is
TIME_SHAPES = (
    ("yyyy-mm-dd hh:mm:ss", re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$")),
    ("iso with +00:00", re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\+00:00$")),
    ("epoch milliseconds", re.compile(r"^\d{13}$")),
    ("dd/mm/yyyy hh:mm", re.compile(r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}$")),
)
TIME_LAYOUTS = {
    "yyyy-mm-dd hh:mm:ss": "%Y-%m-%d %H:%M:%S",
    "iso with +00:00": "%Y-%m-%dT%H:%M:%S%z",
    "dd/mm/yyyy hh:mm": "%d/%m/%Y %H:%M",
}
PLAIN_NUMBER = re.compile(r"^\d{1,9}(\.\d{1,2})?$")
FILE_STAMP = re.compile(r"_(\d{8}T\d{6})\.csv$")

# Lateness buckets in seconds: (label, upper limit)
LATENESS_BUCKETS = (
    ("in the future", 0),
    ("0 to 30 s", 30),
    ("30 s to 2 min", 120),
    ("2 to 30 min", 1_800),
    ("30 min to 2 h", 7_200),
    ("2 to 31 h", 111_600),
    ("over 31 h", sys.maxsize),
)
RUN_GAP_SECONDS = 30
# A real catalogue item turns up again and again; a typo or a made-up id rarely does
CATALOGUE_MIN_SIGHTINGS = 10
WIDE_FILE = len(FEED_COLUMNS) + 1


@dataclass(frozen=True)
class Line:
    """One data line of one file, split into fields."""

    file: str
    landed: datetime
    fields: tuple[str, ...]

    def get(self, column: str) -> str:
        """The value of a column, or an empty string when the line was cut short."""
        index = COLUMN[column]
        return self.fields[index] if index < len(self.fields) else ""

    @property
    def content(self) -> tuple[str, ...]:
        """Everything the line says except its event_id and any extra column."""
        return self.fields[1 : len(FEED_COLUMNS)]


@dataclass(frozen=True)
class FeedFile:
    """One landed file: its name, landing time, header and data lines."""

    name: str
    landed: datetime
    has_header: bool
    width: int
    digest: str
    lines: tuple[Line, ...]


@dataclass
class Table:
    """One section of the report."""

    title: str
    columns: tuple[str, ...]
    rows: list[tuple[object, ...]] = field(default_factory=list)
    note: str = ""


def read_file(path: Path) -> FeedFile:
    """Read one file exactly as it is on disk."""
    text = path.read_text(encoding="utf-8")
    landed = datetime.fromtimestamp(path.stat().st_mtime, tz=timezone.utc)
    rows = [tuple(row) for row in csv.reader(text.splitlines())]
    has_header = bool(rows) and rows[0][:1] == ("event_id",)
    data = rows[1:] if has_header else rows
    width = len(rows[0]) if rows else 0
    lines = tuple(Line(path.name, landed, row) for row in data)
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
    return FeedFile(path.name, landed, has_header, width, digest, lines)


def read_feed(folder: Path) -> list[FeedFile]:
    """Read every feed file under the folder, oldest landing first."""
    files = [read_file(path) for path in folder.rglob("events_*.csv")]
    return sorted(files, key=lambda feed_file: (feed_file.landed, feed_file.name))


def all_lines(files: list[FeedFile]) -> list[Line]:
    """Every data line of every file, in landing order."""
    return [line for feed_file in files for line in feed_file.lines]


def time_shape(value: str) -> str:
    """Name the shape of an event_time value."""
    for name, pattern in TIME_SHAPES:
        if pattern.match(value):
            return name
    return f"other: {value!r}"


def parse_time(value: str) -> datetime | None:
    """Read an event_time as UTC the way the pipeline does; unreadable values give None."""
    shape = time_shape(value)
    try:
        if shape == "epoch milliseconds":
            return datetime.fromtimestamp(int(value) / 1000, tz=timezone.utc)
        parsed = datetime.strptime(value, TIME_LAYOUTS[shape])  # noqa: DTZ007 - utc set below
    except (KeyError, ValueError):
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def split_runs(files: list[FeedFile]) -> list[list[FeedFile]]:
    """Group files into generator runs: a quiet gap of more than 30 s starts a new run."""
    runs: list[list[FeedFile]] = []
    for feed_file in files:
        gap = (feed_file.landed - runs[-1][-1].landed).total_seconds() if runs else None
        if gap is None or gap > RUN_GAP_SECONDS:
            runs.append([])
        runs[-1].append(feed_file)
    return runs


def runs_table(files: list[FeedFile]) -> Table:
    """Files, rows and events per second for each generator run."""
    table = Table(
        "Runs (files grouped by landing time)",
        ("run", "first file", "last file", "files", "data lines", "seconds", "events/s"),
        note="events/s = data lines / seconds between the first and last landing.",
    )
    for number, run in enumerate(split_runs(files), start=1):
        lines = sum(len(feed_file.lines) for feed_file in run)
        seconds = (run[-1].landed - run[0].landed).total_seconds()
        rate = f"{lines / seconds:.1f}" if seconds else "n/a"
        row = (number, run[0].name, run[-1].name, len(run), lines, round(seconds), rate)
        table.rows.append(row)
    return table


def file_shape_table(files: list[FeedFile]) -> Table:
    """How many files have a header, an extra column, or repeat an earlier file exactly."""
    seen: set[str] = set()
    copies = 0
    for feed_file in files:
        copies += feed_file.digest in seen
        seen.add(feed_file.digest)
    table = Table("File shape", ("measure", "files"))
    table.rows += [
        ("all files", len(files)),
        ("no header line", sum(not f.has_header for f in files)),
        (f"extra {EXTRA_COLUMN} column", sum(f.has_header and f.width == WIDE_FILE for f in files)),
        ("byte-for-byte copy of an earlier file", copies),
    ]
    return table


def counter_table(title: str, counts: Counter[str], label: str = "value") -> Table:
    """A two-column table from a counter, most common first."""
    rows: list[tuple[object, ...]] = [(repr(key), count) for key, count in counts.most_common()]
    return Table(title, (label, "lines"), rows)


def column_counts(lines: list[Line], column: str) -> Counter[str]:
    """Count every distinct value of one column."""
    return Counter(line.get(column) for line in lines)


def blanks_table(lines: list[Line]) -> Table:
    """How many complete lines leave each column empty."""
    complete = [line for line in lines if len(line.fields) >= len(FEED_COLUMNS)]
    table = Table("Empty values (complete lines only)", ("column", "empty", "share"))
    for column in FEED_COLUMNS:
        empty = sum(not line.get(column).strip() for line in complete)
        table.rows.append((column, empty, f"{empty / len(complete):.2%}"))
    return table


def time_shape_table(lines: list[Line]) -> Table:
    """How event_time is written, and which values cannot be read at all."""
    counts = Counter(time_shape(line.get("event_time")) for line in lines)
    unreadable = sum(parse_time(line.get("event_time")) is None for line in lines)
    table = counter_table("event_time shapes", counts, "shape")
    table.note = f"lines whose time cannot be read in any layout: {unreadable}"
    return table


def lateness_seconds(line: Line) -> float | None:
    """Seconds between the event and its file landing; None when the time is unreadable."""
    moment = parse_time(line.get("event_time"))
    return None if moment is None else (line.landed - moment).total_seconds()


def bucket(seconds: float) -> str:
    """The lateness bucket a number of seconds falls in."""
    return next(label for label, limit in LATENESS_BUCKETS if seconds < limit)


def lateness_table(lines: list[Line]) -> Table:
    """How late events arrive: file landing time minus event time."""
    counts: Counter[str] = Counter()
    for line in lines:
        seconds = lateness_seconds(line)
        if seconds is not None:
            counts[bucket(seconds)] += 1
    rows: list[tuple[object, ...]] = [(label, counts[label]) for label, _ in LATENESS_BUCKETS]
    return Table("Lateness (landing minus event time)", ("bucket", "lines"), rows)


def lateness_by_shape_table(lines: list[Line]) -> Table:
    """Median lateness per time shape; a shape off by hours points at a time-zone mistake."""
    seconds_by_shape: defaultdict[str, list[float]] = defaultdict(list)
    for line in lines:
        seconds = lateness_seconds(line)
        if seconds is not None:
            seconds_by_shape[time_shape(line.get("event_time"))].append(seconds)
    table = Table("Median lateness by time shape", ("shape", "lines", "median seconds"))
    for shape, values in sorted(seconds_by_shape.items()):
        table.rows.append((shape, len(values), round(statistics.median(values), 1)))
    return table


def price_table(lines: list[Line]) -> Table:
    """Price values that are not plain numbers, and how many products carry each one."""
    products: defaultdict[str, set[str]] = defaultdict(set)
    for line in lines:
        price = line.get("unit_price")
        if not PLAIN_NUMBER.match(price.strip()):
            products[price].add(line.get("product_id"))
    counts = Counter(line.get("unit_price") for line in lines)
    table = Table("unit_price values that are not plain numbers", ("value", "lines", "products"))
    for price, product_ids in sorted(products.items()):
        table.rows.append((repr(price), counts[price], len(product_ids)))
    return table


def price_per_product_table(lines: list[Line]) -> Table:
    """How many different cedi prices each product carries."""
    prices: defaultdict[str, set[str]] = defaultdict(set)
    for line in lines:
        price = line.get("unit_price").strip()
        if line.get("currency") == "GHS" and PLAIN_NUMBER.match(price):
            prices[line.get("product_id")].add(price)
    spread = Counter(len(values) for values in prices.values())
    table = Table("Different GHS prices per product_id", ("prices", "product ids"))
    table.rows.extend(sorted(spread.items()))
    return table


def product_group(product_id: str, sightings: int) -> str:
    """The group a product id falls in: empty, seen often, or seen rarely."""
    if not product_id.strip():
        return "empty"
    return (
        "seen 10 times or more" if sightings >= CATALOGUE_MIN_SIGHTINGS else "seen under 10 times"
    )


def product_table(lines: list[Line]) -> Table:
    """Product ids by how often they appear; real catalogue items appear many times."""
    counts = column_counts(lines, "product_id")
    groups: defaultdict[str, list[str]] = defaultdict(list)
    for product_id, sightings in counts.items():
        groups[product_group(product_id, sightings)].append(product_id)
    table = Table("product_id", ("group", "distinct ids", "lines", "smallest", "largest"))
    for name, product_ids in sorted(groups.items()):
        numbers = sorted(int(key) for key in product_ids if key.strip().isdigit())
        span = (numbers[0], numbers[-1]) if numbers else ("", "")
        table.rows.append((name, len(product_ids), sum(counts[key] for key in product_ids), *span))
    return table


def event_id_table(lines: list[Line]) -> Table:
    """Repeats of event_id: inside a file, across files, same content or different."""
    first_seen: dict[str, Line] = {}
    counts: Counter[str] = Counter()
    for line in lines:
        event_id = line.get("event_id")
        first = first_seen.setdefault(event_id, line)
        if first is line:
            counts["first copy of an event_id"] += 1
            continue
        place = "same file" if first.file == line.file else "a later file"
        match = "same content" if first.content == line.content else "different content"
        counts[f"repeat in {place}, {match}"] += 1
    return counter_table("event_id repeats", counts, "kind")


def reused_id_table(lines: list[Line]) -> Table:
    """For a repeated id with different content: is the line a copy of another line in its file."""
    first_seen: dict[str, Line] = {}
    by_file: defaultdict[str, Counter[tuple[str, ...]]] = defaultdict(Counter)
    for line in lines:
        by_file[line.file][line.content] += 1
    counts: Counter[str] = Counter()
    for line in lines:
        first = first_seen.setdefault(line.get("event_id"), line)
        if first is not line and first.content != line.content:
            copied = by_file[line.file][line.content] > 1
            counts["copies another line of its own file" if copied else "unique content"] += 1
    return counter_table("Reused event_id with different content", counts, "what the line is")


def canonical(value: str) -> str:
    """The clean event name, or the raw value when it is unknown."""
    return EVENT_TYPE_SPELLINGS.get(value.strip().lower(), value)


def funnel_table(lines: list[Line]) -> Table:
    """For each purchase-like spelling, what the same session did just before it."""
    sessions: defaultdict[str, list[tuple[datetime, str]]] = defaultdict(list)
    for line in lines:
        moment = parse_time(line.get("event_time"))
        if line.get("session_id") and moment is not None:
            sessions[line.get("session_id")].append((moment, line.get("event_type")))
    counts: Counter[str] = Counter()
    for events in sessions.values():
        events.sort()
        for (_, before), (_, spelling) in itertools.pairwise(events):
            if canonical(spelling) == "purchase":
                counts[f"{spelling!r} after {canonical(before)}"] += 1
    return counter_table("What comes just before a purchase-like event", counts, "pair")


def category_table(lines: list[Line]) -> Table:
    """Every category spelling and what it is mapped to."""
    counts = column_counts(lines, "category")
    table = Table("category spellings", ("value", "lines", "maps to"))
    for value, count in counts.most_common():
        table.rows.append((repr(value), count, CATEGORY_SPELLINGS.get(value.strip().lower(), "?")))
    return table


def guest_table(lines: list[Line]) -> Table:
    """Sessions with no customer_id, and whether a session ever mixes the two."""
    customers: defaultdict[str, set[bool]] = defaultdict(set)
    for line in lines:
        if line.get("session_id"):
            customers[line.get("session_id")].add(bool(line.get("customer_id")))
    kinds = Counter(
        "mixed" if len(flags) > 1 else ("signed in" if True in flags else "guest")
        for flags in customers.values()
    )
    return counter_table("Sessions by customer_id", kinds, "session kind")


def quantity_table(lines: list[Line]) -> Table:
    """Quantity values per clean event type."""
    counts = Counter(
        f"{canonical(line.get('event_type'))}: {line.get('quantity')}" for line in lines
    )
    return counter_table("quantity by event type", counts, "event type: quantity")


def file_clock_table(files: list[FeedFile]) -> Table:
    """The time stamped in each file name against the file's landing time."""
    offsets: Counter[int] = Counter()
    for feed_file in files:
        stamp = FILE_STAMP.search(feed_file.name)
        if stamp:
            named = datetime.strptime(stamp.group(1), "%Y%m%dT%H%M%S")  # noqa: DTZ007 - compared below
            seconds = (feed_file.landed.replace(tzinfo=None) - named).total_seconds()
            offsets[round(seconds / 3600)] += 1
    table = Table("Landing time minus file-name time, in whole hours", ("hours", "files"))
    table.rows.extend(sorted(offsets.items()))
    return table


def render(table: Table) -> str:
    """Turn a table into markdown."""
    head = "| " + " | ".join(table.columns) + " |"
    rule = "|" + "|".join("---" for _ in table.columns) + "|"
    body = ["| " + " | ".join(str(cell) for cell in row) + " |" for row in table.rows]
    note = [f"\n{table.note}"] if table.note else []
    return "\n".join([f"### {table.title}\n", head, rule, *body, *note, ""])


def first_copies(files: list[FeedFile]) -> list[FeedFile]:
    """Files minus byte-for-byte copies of earlier files (a re-upload), oldest first."""
    seen: set[str] = set()
    kept = []
    for feed_file in files:
        if feed_file.digest not in seen:
            kept.append(feed_file)
        seen.add(feed_file.digest)
    return kept


def build_report(files: list[FeedFile]) -> list[Table]:
    """Every section of the profile, in reading order.

    Re-uploaded copies would count every value twice and look hours late, so the value
    tables use each file's first copy only; the repeat tables use every file.

    Returns:
        The markdown of each section, in the order the profile prints them.
    """
    every_line = all_lines(files)
    lines = all_lines(first_copies(files))
    width_counts = Counter(str(len(line.fields)) for line in lines)
    return [
        runs_table(files),
        file_shape_table(files),
        counter_table("Fields per data line", width_counts, "fields"),
        blanks_table(lines),
        counter_table("event_type spellings", column_counts(lines, "event_type")),
        funnel_table(lines),
        category_table(lines),
        time_shape_table(lines),
        lateness_table(lines),
        lateness_by_shape_table(lines),
        counter_table("currency", column_counts(lines, "currency")),
        price_table(lines),
        price_per_product_table(lines),
        quantity_table(lines),
        product_table(lines),
        event_id_table(every_line),
        reused_id_table(every_line),
        guest_table(lines),
        counter_table("city", column_counts(lines, "city")),
        counter_table("device", column_counts(lines, "device")),
        file_clock_table(files),
    ]


def main(argv: list[str]) -> int:
    """Profile the folder named on the command line and print the report."""
    if len(argv) != 1:
        sys.stderr.write("usage: explore_feed.py <landing folder>\n")
        return 2
    files = read_feed(Path(argv[0]))
    if not files:
        sys.stderr.write(f"no events_*.csv files under {argv[0]}\n")
        return 1
    copies = len(files) - len(first_copies(files))
    sys.stdout.write(f"# Feed profile: {len(files)} files, {copies} of them re-uploaded copies\n\n")
    sys.stdout.write("\n".join(render(table) for table in build_report(files)))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
