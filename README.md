# DE05B-Live-Shopper-Activity-at-Kloud-Kart

Kloud Kart's website drops a small CSV file of shopper events (views, cart adds, purchases)
into a folder every few seconds. This project keeps PostgreSQL up to date with those events,
including a live scoreboard per category, and proves three things about the numbers:
nothing is counted twice, nothing is lost, and every row is accounted for.

## How it works

```
landing/ (new CSV files)
  │  Spark Structured Streaming reads each new file as plain text, every few seconds
  ▼
clean (Spark built-in functions only)
  │  one spelling per event type and category, UTC times, prices in cedis
  │  rows that cannot be trusted keep their exact text and a reason
  ▼
foreachBatch → one PostgreSQL transaction per micro-batch
  1. claim the batch       (a batch Spark hands over twice is applied once)
  2. insert new events     (event_id + content fingerprint is the key; a re-upload adds nothing)
  3. move the scoreboard   (by the new events only)
  4. keep the quarantine, and one row per file saying what happened to every line
```

Processed files are moved to `landing/_archive/`, never deleted: the feed is evidence.

## Tables

| Table | What it holds | Key |
|---|---|---|
| `events` | one clean row per event | `(event_id, row_hash)` |
| `scoreboard` | views, cart adds and purchases per minute and category | `(event_minute, category)` |
| `quarantine` | rejected rows: exact text, file and reason | id |
| `processed_batches` | one row per applied micro-batch | `(stream_name, batch_id)` |
| `processed_files` | per file: lines, headers, written, duplicates, quarantined, commit time | `(stream_name, file_name)` |

The tables are created by the job on start-up from [jobs/sql/001_tables.sql](jobs/sql/001_tables.sql).

## Run it

You need Docker Desktop and Python 3 on the host. Commands are for PowerShell, from this folder.

1. Copy the example settings and set **one** strong password in both `POSTGRES_PASSWORD`
   and `PGPASSWORD`. Add `COHORT=<your cohort>`. `.env` is never committed.

   ```powershell
   Copy-Item "resources Module 05/resources Module 5B/.env.example" .env
   python -c "import secrets; print(secrets.token_urlsafe(24))"
   ```

2. Start PostgreSQL and the Spark container (pinned to 2 CPUs and 4 GB):

   ```powershell
   docker compose up -d --build
   ```

3. Start the streaming job. It keeps running until stopped:

   ```powershell
   docker compose exec spark spark-submit /opt/kloudkart/jobs/stream_events.py
   ```

   Settings are environment variables, passed with `-e`: `STREAM_NAME` (default
   `events_v1`), `TRIGGER_SECONDS` (5), `MAX_FILES_PER_TRIGGER` (50),
   `LATE_AFTER_MINUTES` (30).

4. Start the feed in a second terminal:

   ```powershell
   python "resources Module 05/resources Module 5B/event_generator.py" --cohort $env:COHORT --out ./landing
   ```

5. Check the numbers:

   ```powershell
   docker compose exec spark python3 /opt/kloudkart/jobs/reconcile.py events_v1
   docker compose exec spark python3 /opt/kloudkart/jobs/latency.py events_v1
   ```

## Other tools

| Command | What it does |
|---|---|
| `python jobs/explore_feed.py landing` | profiles the raw feed as text (no Spark needed) |
| `jobs/reconcile.py <stream>` | files on disk against the tables, and the scoreboard against a recount; prints `balanced` or every difference |
| `jobs/latency.py <stream> [since] [until]` | landed-to-queryable time per file: median, 95th percentile, worst |

## Checks and tests

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
.\.venv\Scripts\python.exe -m pip install --no-deps pyspark-client==4.1.4
.\.venv\Scripts\python.exe -m pre_commit install
.\.venv\Scripts\pre-commit.exe run --all-files
```

The hooks run ruff (all rule sets), pylint (10/10), mypy (strict), bandit, vulture, xenon,
sqlfluff, detect-secrets and the host tests. The Spark and database tests run in the
container:

```powershell
docker compose exec spark python3 -m pytest /opt/kloudkart/jobs/tests
```

## Project layout

```
jobs/                     mounted into the Spark container as /opt/kloudkart/jobs
├── stream_events.py      the streaming job
├── reconcile.py          top-to-bottom reconciliation
├── latency.py            landed-to-queryable report
├── explore_feed.py       raw feed profile
├── kloudkart/            shared code: settings, feed shape, cleaning, database, batch writer
├── sql/                  table definitions
└── tests/
docs/                     findings, decisions and reports
docker-compose.yml        the course's file, with two paths pointed at the resources folder
```

## Security

No password is written anywhere except `.env`, which Git never sees. The code connects with
`psycopg.connect()` and no arguments: psycopg reads `PGHOST`, `PGUSER`, `PGPASSWORD` and the
rest from the environment. No connection string is built or printed.
