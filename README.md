# DE05B-Live-Shopper-Activity-at-Kloud-Kart

Kloud Kart's website drops a small CSV file of shopper events (views, cart adds, purchases)
into a folder every few seconds. This project keeps PostgreSQL up to date with those events,
including a live scoreboard per category and device, and proves three things about the
numbers: nothing is counted twice, nothing is lost, and every row is accounted for.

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

Measured on a laptop (Intel i5-8265U), with the Spark container pinned to 2 CPUs and 4 GB:
on today's normal feed a file's rows are queryable after a median of 3.3 s, a 95th
percentile of 5.5 s and a worst of 8.1 s (200 live files, 0 over the 30-second target).
Details in [docs/latency_report.md](docs/latency_report.md).

## Tables

| Table | What it holds | Key |
|---|---|---|
| `events` | one clean row per event | `(event_id, row_hash)` |
| `scoreboard_v3` | the live scoreboard: views, cart adds, purchases and units purchased per minute, category and device | `(event_minute, category, device)` |
| `scoreboard`, `scoreboard_v2` | the scoreboard before drill 2 (per minute and category); kept as the record, no longer moving | `(event_minute, category)` |
| `quarantine` | rejected rows: exact text, file and reason | id |
| `processed_batches` | one row per applied micro-batch | `(stream_name, batch_id)` |
| `processed_files` | per file: lines, headers, written, duplicates, quarantined, commit time | `(stream_name, file_name)` |

The job creates the tables and the `cart_to_purchase_live` view on start-up, from every file
in [jobs/sql/](jobs/sql/) except `002_queries.sql` (ready-made queries for Nana's analyst).

The scoreboard rule changed in drill 2 (20 Dec 2026), to add devices and units purchased.
No change had been handed out for the drill, so this one was chosen as a realistic request.
The live stream moved from `events_v2` to `events_v3`, with a new checkpoint and history
rebuilt from `events`. See [docs/evidence/drill2_live.md](docs/evidence/drill2_live.md).

## Run it

You need Docker Desktop and Python 3 on the host. Commands are for PowerShell, from this folder.

1. Copy the example settings and set **one** strong password in both `POSTGRES_PASSWORD`
   and `PGPASSWORD`. Add `COHORT=<your cohort>`, and set `CHECKPOINT_DIR=spark_checkpoints`
   so the checkpoint lives on a Docker volume (ADR 05: on the OneDrive folder a restart
   took 98 s, on the volume 16 to 20 s). `.env` is never committed.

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
   docker compose exec spark spark-submit --master "local[2]" /opt/kloudkart/jobs/stream_events.py
   ```

   `local[2]` matches the container's 2 CPUs. Settings are environment variables, passed
   with `-e`: `STREAM_NAME` (default `events_v3`), `SCOREBOARD_TABLE` (`scoreboard_v3`),
   `TRIGGER_SECONDS` (5), `MAX_FILES_PER_TRIGGER` (50), `LATE_AFTER_MINUTES` (30).

   To stop it cleanly between two batches:

   ```powershell
   docker compose exec spark touch /opt/kloudkart/checkpoints/events_v3.stop
   ```

   Starting, stopping, checking and recovering are in [docs/runbook.md](docs/runbook.md).

4. Start the feed in a second terminal:

   ```powershell
   python "resources Module 05/resources Module 5B/event_generator.py" --cohort <your cohort> --out ./landing
   ```

5. Check the numbers:

   ```powershell
   docker compose exec spark python3 /opt/kloudkart/jobs/reconcile.py --all
   docker compose exec spark python3 /opt/kloudkart/jobs/latency.py events_v3
   ```

## Other tools

| Command | What it does |
|---|---|
| `python jobs/explore_feed.py landing` | profiles the raw feed as text (no Spark needed) |
| `jobs/reconcile.py --all` (or stream names) | files on disk against the tables, and the scoreboard against a recount; prints `balanced` or every difference |
| `jobs/latency.py <stream> [since] [until]` | landed-to-queryable time per file: median, 95th percentile, worst |
| `jobs/canary.py` | drops a header-only file and times it to queryable; adds no event |
| `jobs/freshness_alert.py` | emails on-call when a landed file waits over 30 s (run in its own container, with `--profile alerts` for Mailpit) |
| `jobs/rebuild_scoreboard.py` | recounts a scoreboard table from events in one transaction (drill 2) |
| `jobs/baseline_poller.py` | the plain-Python design without Spark, for the load test (ADR 01) |
| `python tools/load_test.py <stream> <container> <rate> <minutes> [--flash-sale]` | one load-test step: rate achieved, latency, CPU and memory |

## Checks and tests

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
.\.venv\Scripts\python.exe -m pip install --no-deps pyspark-client==4.1.4
.\.venv\Scripts\python.exe -m pre_commit install
.\.venv\Scripts\pre-commit.exe run --all-files
```

The hooks run ruff (all rule sets), pylint (10/10), mypy (strict), bandit, vulture, xenon,
sqlfluff, detect-secrets and the host tests. The Spark and database tests run in a
throwaway container from the same image (Git Bash shown; it needs `MSYS_NO_PATHCONV=1`):

```bash
MSYS_NO_PATHCONV=1 docker compose run --rm --no-deps -T -e HOME=/tmp spark bash -c \
  'pip install -q --user pytest; export PYTHONPATH=/opt/spark/python:$(ls /opt/spark/python/lib/py4j-*.zip):$PYTHONPATH;
   cd /opt/kloudkart/jobs && python3 -m pytest -q -p no:cacheprovider tests'
```

Last run: 101 passed in the container, 57 passed on the host.

A clean copy cloned from GitHub was also run end to end: build, tests, a live feed, a
re-upload, and a balanced reconciliation each time. See
[docs/evidence/fresh_clone_run.md](docs/evidence/fresh_clone_run.md).

## Project layout

```
jobs/                     mounted into the Spark container as /opt/kloudkart/jobs
├── stream_events.py      the streaming job
├── reconcile.py          top-to-bottom reconciliation
├── latency.py            landed-to-queryable report
├── canary.py             independent latency check
├── freshness_alert.py    the freshness alert
├── rebuild_scoreboard.py drill 2: recount a scoreboard from events
├── baseline_poller.py    the simpler design, without Spark
├── explore_feed.py       raw feed profile
├── three_sinks.py        the three-sink comparison behind ADR 03
├── kloudkart/            shared code: settings, feed shape, cleaning, scoreboard rule, database, batch writer
├── sql/                  tables, the cart-to-purchase view, Nana's queries
└── tests/
tools/
├── load_test.py          one load-test step
└── tests/
docs/                     findings, decisions (ADRs), runbook, reports, memo
└── evidence/             raw outputs of every run quoted (index in its README)
docker-compose.yml        the course's file, with two paths pointed at the resources folder
```

## Security

No password is written anywhere except `.env`, which Git never sees. The code connects with
`psycopg.connect()` and no arguments: psycopg reads `PGHOST`, `PGUSER`, `PGPASSWORD` and the
rest from the environment. No connection string is built or printed.

## Not done

- **The queue stretch (Kafka) was not built.** When it was planned, the laptop had under
  1 GB free on C:, and Docker's 9.7 GB of memory was already shared by the Spark
  container (4 GB) and the database. ADR 01 gives a plain answer on what would survive the
  swap, from reading the code, and when a queue would change the verdict.
- **The row-by-row writer was not built or timed.** ADR 02 rejects it on round trips
  per batch; that figure is arithmetic, not a measurement.
