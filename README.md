# DE05B-Live-Shopper-Activity-at-Kloud-Kart

[![checks](https://github.com/techwithsem/DE05B-Live-Shopper-Activity-at-Kloud-Kart/actions/workflows/checks.yml/badge.svg)](https://github.com/techwithsem/DE05B-Live-Shopper-Activity-at-Kloud-Kart/actions/workflows/checks.yml)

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

The scoreboard rule changed in drill 2 (20 Dec 2026): one row per minute, category **and
device**, with **units purchased** added. No change had been handed out for the drill, so
this one was chosen: it changes both the key and the measures, which the old table cannot
hold. The live stream moved from `events_v2` to `events_v3`, with a new checkpoint and
history rebuilt from `events`. The change counted as correct only if three checks held, and
all three did ([docs/evidence/drill2_live.md](docs/evidence/drill2_live.md)):

1. **Splitting by device moves no count.** Summed over devices, the rebuilt table equals
   the old one at the stop: 1,000,784 views, 156,676 cart adds and 35,044 purchases in
   both. Units purchased, the new measure, came to 48,688.
2. **Every new cell equals a fresh count of `events`** under the new rule. This was checked
   before the rebuild committed, and again after the drill.
3. **The switch skipped nothing and counted nothing twice.** `reconcile.py --all` said
   balanced over all 16,010 files on disk (1,395,988 lines). A re-upload adds no units
   either (`test_scoreboard.py`).

## Run it

You need Docker Desktop and Python 3 on the host. Commands are for PowerShell, from this folder.

1. Copy the example settings, [.env.example](.env.example), to `.env`. Fill in your cohort
   and **one** strong password, used for both `POSTGRES_PASSWORD` and `PGPASSWORD`; the
   second command makes one. The example already keeps the checkpoint on a Docker volume
   (`CHECKPOINT_DIR=spark_checkpoints`; ADR 04: on the OneDrive folder a restart took 98 s,
   on the volume 16 to 20 s). `.env` is never committed.

   ```powershell
   Copy-Item .env.example .env
   python -c "import secrets; print(secrets.token_urlsafe(24))"
   ```

   The course's own files are committed with the project, under
   `resources Module 05/resources Module 5B/`. `docker-compose.yml` builds the Spark image
   from that folder and mounts the generator from it, so keep it where it is, and quote its
   name, which has spaces. If it is missing, restore it with
   `git checkout -- "resources Module 05"`.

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

6. Optional: start the freshness alert as a service. Docker restarts it if it crashes or
   the machine reboots; its emails land in Mailpit at http://localhost:8025.

   ```powershell
   docker compose --profile alerts up -d
   ```

## Reading a queue instead of the folder (the stretch)

The same job reads a Kafka-API topic when its stream name starts with `kafka_`; only the
reader changes. Why, what it costs, and the dated recommendation (keep the folder for now)
are in [ADR 06](docs/decisions/ADR-06-queue-swap.md). The proof ran in its own database,
`kloudkart_kafka`, so the cohort's repeated ids never reach the live tables.

```powershell
docker compose --profile kafka up -d redpanda
docker compose exec redpanda rpk topic create shopper-events -p 3
docker compose exec db psql -U kloudkart -c "CREATE DATABASE kloudkart_kafka"
docker compose exec -e STREAM_NAME=kafka_v1 -e PGDATABASE=kloudkart_kafka spark spark-submit --master "local[2]" /opt/kloudkart/jobs/stream_events.py
python -m pip install --require-hashes -r alert/requirements.txt
python "resources Module 05/resources Module 5B/event_generator.py" --cohort <your cohort> --sink kafka --bootstrap localhost:19092 --topic shopper-events
docker compose exec -e STREAM_NAME=kafka_v1 -e PGDATABASE=kloudkart_kafka spark spark-submit --master "local[2]" --driver-memory 1g /opt/kloudkart/jobs/reconcile_topic.py --all
```

The generator's `--sink kafka` needs kafka-python. `alert/requirements.txt` pins it by
hash, for the alert's image and for this step. The topic stream's stop file is
`/opt/kloudkart/checkpoints/kafka_v1.stop`. Each batch also records where it ended, per
partition, in the table `topic_offsets`, in the same transaction as its rows. So if a
checkpoint is lost, a new stream can start exactly where the old one stopped, instead of
re-reading the whole topic. Watch a topic stream with a second freshness alert:

```powershell
docker compose exec -e STREAM_NAME=kafka_v2 -e RESUME_FROM=kafka_v1 -e PGDATABASE=kloudkart_kafka spark spark-submit --master "local[2]" /opt/kloudkart/jobs/stream_events.py
docker compose run -d --rm --no-deps --name alert_kafka_v2 -e STREAM_NAME=kafka_v2 -e PGDATABASE=kloudkart_kafka freshness_alert
```

The runbook's section 9 covers the topic.

## Other tools

| Command | What it does |
|---|---|
| `python jobs/explore_feed.py landing` | profiles the raw feed as text (no Spark needed) |
| `jobs/reconcile.py --all` (or stream names) | files on disk against the tables, and the scoreboard against a recount; prints `balanced` or every difference |
| `jobs/reconcile_topic.py --all` | the same checks for a topic stream, against the messages on the topic (run with `spark-submit`) |
| `jobs/latency.py <stream> [since] [until]` | landed-to-queryable time per file: median, 95th percentile, worst |
| `jobs/canary.py` | drops a header-only file and times it to queryable; adds no event |
| `jobs/freshness_alert.py` | emails on-call when the feed waits over 30 s: a landed file, or for a topic stream an unread message; runs as the `freshness_alert` service (`--profile alerts`, defined in `docker-compose.override.yml`, image built from `alert/`) |
| `jobs/rebuild_scoreboard.py` | recounts a scoreboard table from events in one transaction (drill 2) |
| `jobs/baseline_poller.py` | the plain-Python design without Spark, for the load test (ADR 01) |
| `jobs/drill.py <earliest s> <latest s>` | drill 1 without warning: kills the job in the middle of a batch at a random moment it keeps secret; run it detached (`docker compose exec -d spark python3 /opt/kloudkart/jobs/drill.py 120 420`) |
| `python tools/load_test.py <stream> <container> <rate> <minutes> [--flash-sale]` | one load-test step: rate achieved, latency, CPU and memory |

## Checks and tests

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
.\.venv\Scripts\python.exe -m pip install --no-deps -r requirements-spark-typing.txt
.\.venv\Scripts\python.exe -m pre_commit install
.\.venv\Scripts\pre-commit.exe run --all-files
```

The hooks run ruff (all rule sets), pylint (10/10), mypy (strict), bandit, vulture, xenon,
sqlfluff, detect-secrets and the host tests. ruff runs with its preview rules on. On GitHub,
[.github/workflows/checks.yml](.github/workflows/checks.yml) runs the same hooks and
pip-audit on every push, then builds the Spark image and runs the container tests.
`requirements-spark-typing.txt` holds only `pyspark-client`, so the type checker can read
Spark's code; `--no-deps` leaves out its large extras (pandas, pyarrow, grpcio), which no
check imports.

The Spark and database tests run in a throwaway container from the same image. The test
tools come from [jobs/tests/requirements.txt](jobs/tests/requirements.txt), every one
pinned, so the image itself stays the course's. In PowerShell:

```powershell
docker compose run --rm --no-deps -T -e HOME=/tmp spark bash -c 'python3 -m pip install -q --user --no-warn-script-location -r /opt/kloudkart/jobs/tests/requirements.txt && export PYTHONPATH=/opt/spark/python:$(ls /opt/spark/python/lib/py4j-*.zip):$PYTHONPATH && cd /opt/kloudkart/jobs && python3 -m pytest -q -p no:cacheprovider tests'
```

In Git Bash, put `MSYS_NO_PATHCONV=1` in front, or Git Bash rewrites the container paths:

```bash
MSYS_NO_PATHCONV=1 docker compose run --rm --no-deps -T -e HOME=/tmp spark bash -c \
  'python3 -m pip install -q --user --no-warn-script-location -r /opt/kloudkart/jobs/tests/requirements.txt && export PYTHONPATH=/opt/spark/python:$(ls /opt/spark/python/lib/py4j-*.zip):$PYTHONPATH && cd /opt/kloudkart/jobs && python3 -m pytest -q -p no:cacheprovider tests'
```

Last run (21 Dec 2026, 05:27 UTC): 181 passed in the container, with statement coverage of
97% of the application code (1,204 statements, 37 not run); 96 passed on the host, where 90
more skip because they need Spark or the database. Coverage comes from running the same
tests under `python3 -m coverage run --source=/opt/kloudkart/jobs --omit="*/tests/*" -m pytest`,
then `python3 -m coverage report`. Every test starts pointed at a schema that does not exist, until its
own scratch schema takes over, so no test can write into the live tables.

A clean copy cloned from GitHub was also run end to end: build, tests, a live feed, a
re-upload, and a balanced reconciliation each time. See
[docs/evidence/fresh_clone_run.md](docs/evidence/fresh_clone_run.md).

## Project layout

```
jobs/                     mounted into the Spark container as /opt/kloudkart/jobs
├── stream_events.py      the streaming job
├── reconcile.py          top-to-bottom reconciliation
├── reconcile_topic.py    the same, for a stream that reads the topic
├── latency.py            landed-to-queryable report
├── canary.py             independent latency check
├── freshness_alert.py    the freshness alert
├── rebuild_scoreboard.py drill 2: recount a scoreboard from events
├── drill.py              drill 1 without warning: a kill at a secret moment
├── baseline_poller.py    the simpler design, without Spark
├── explore_feed.py       raw feed profile
├── three_sinks.py        the three-sink comparison behind ADR 02
├── kloudkart/            shared code: settings, feed shape, cleaning, scoreboard rule, database, batch writer, topic reader, topic positions and lag
├── sql/                  tables, the cart-to-purchase view, Nana's queries
└── tests/
tools/
├── load_test.py          one load-test step
└── tests/
docs/                     findings, decisions (ADRs), runbook, reports, memo
└── evidence/             raw outputs of every run quoted (index in its README)
docker-compose.yml        the course's file, with two paths pointed at the resources folder
docker-compose.override.yml  additions: the freshness alert as a service
alert/                    the alert's image: the Spark image plus kafka-python, pinned by hash
.github/workflows/        the checks and container tests on every push
LICENSE                   MIT
```

## Security

No password is written anywhere except `.env`, which Git never sees. The code connects with
`psycopg.connect()` and no arguments: psycopg reads `PGHOST`, `PGUSER`, `PGPASSWORD` and the
rest from the environment. No connection string is built or printed.

## Known gaps

Everything the documents leave open, in one place:

- **The streaming job does not restart itself after a crash.** The alert does (it is a
  service), but the job is started by hand with the runbook's command (post-mortem,
  follow-up 5).
- **The alert forgets that it was firing when it restarts,** so a restart during an outage
  sends a second `[FIRING]` with no `[RESOLVED]` between them. The runbook, section 4, says
  how to read that (post-mortem, follow-up 9).
- **Why some restarts take 40 s to 1 min 51 s was not found.** Earlier restarts on the same
  volume took 16 to 20 s (post-mortem, follow-up 10; ADR 04).
- **Upstream silence raises no alert.** If the shop stops sending files, nothing is
  waiting, the lag is 0 and nothing fires (ADR 05).
- **Drill 2's change was chosen by us,** because none was handed out (above).
- **The row-by-row writer was not built or timed.** ADR 02 rejects it on round trips per
  batch; that figure is arithmetic, not a measurement.
- **Some limits were not measured:** latency over many hours (the latency report's longest
  run was 10 minutes, and drill 2 then measured one hour), latency on battery or after
  sleep, and the plain-Python poller's breaking point, which is above 1,600 events per
  second (docs/latency_report.md, docs/evidence/drill2_live.md, docs/load_test.md).
- **A topic keeps messages for 7 days only.** The folder's archive keeps every file; a
  topic would need an archive of its own before the swap (ADR 06).
- **Unattended runs need the laptop on its charger** (post-mortem, follow-up 7). On 20 Dec
  the laptop slept twice on a critical battery, and both times are recorded where they
  touched a run.
