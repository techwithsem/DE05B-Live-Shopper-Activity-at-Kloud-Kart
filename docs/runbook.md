# Runbook: the Kloud Kart live feed

For the teammate on call. You do not need to know the code to follow it. Commands run
from the project folder (`DE05B`).

**In Git Bash,** put `MSYS_NO_PATHCONV=1` in front of every `docker compose exec` that names
a path starting with `/opt` (Git Bash otherwise rewrites the path). In PowerShell, type the
commands as they are.

## 1. What runs, in one paragraph

The shop drops a small CSV file into `landing/` every few seconds. A streaming job
(`stream_events.py`, Spark, in the `spark` container) picks up new files every 5 seconds,
cleans every line, and writes them to the PostgreSQL database (the `db` container) in one
transaction per batch:

- good rows go to `events`;
- bad rows go to `quarantine`, with their exact text and a reason;
- the per-minute counts, per category and device, go to `scoreboard_v3`;
- every file gets a line in `processed_files`, with the time it became queryable.

Done files move to `landing/_archive/`. They are never deleted: they are the evidence.

The job (stream name `events_v3` since drill 2) remembers where it is in a **checkpoint**
folder, `/opt/kloudkart/checkpoints/events_v3`
inside the `spark` container. That folder lives on a Docker volume (`spark_checkpoints`,
set by `CHECKPOINT_DIR=spark_checkpoints` in `.env`), not in the project folder: on the
OneDrive project folder every restart took over a minute (ADR 04). Look at it with
`docker compose exec spark ls /opt/kloudkart/checkpoints/events_v3`. The database also
remembers every batch it applied (`processed_batches`) and every event it stored, so a
batch or a file that arrives twice is never counted twice.

## 2. Start, stop and check

**Start the containers** (once, after a reboot):

```bash
docker compose up -d
```

**Start the job.** Run it in its own Git Bash window and leave the window open. The log goes
to `logs/`.

```bash
mkdir -p logs
MSYS_NO_PATHCONV=1 docker compose exec -T spark spark-submit --master "local[2]" \
  --conf spark.ui.showConsoleProgress=false /opt/kloudkart/jobs/stream_events.py \
  >> logs/stream_events_v3.log 2>&1
```

`--master "local[2]"` matters: the container has 2 CPUs, and Spark would otherwise plan for
the whole laptop.

**Stop the job cleanly** (between two batches, never in the middle of one):

```bash
docker compose exec spark touch /opt/kloudkart/checkpoints/events_v3.stop
```

Within a few seconds the log says `stop file found: stopping events_v3 between batches` and
the job ends. The job removes the stop file itself.

**Is it running?**

```bash
docker compose exec spark pgrep -af stream_events.py
```

Two lines (a Java one and a Python one) mean it is running. Nothing means it is not.
The Spark UI at <http://localhost:4040> also answers only while the job runs.

**What did it do last?**

```bash
tail -5 logs/stream_events_v3.log
```

A healthy line looks like
`INFO events_v3 batch 3: 686 lines, {'duplicate': 7, 'header': 9, 'quarantined': 4, 'written': 666}`.

**Is everything accounted for?** Run this when the feed is quiet. While files are still
arriving, the newest few always show as "not processed yet".

```bash
MSYS_NO_PATHCONV=1 docker compose exec -T spark python3 /opt/kloudkart/jobs/reconcile.py --all
```

It ends with `balanced`, or lists every difference and exits with code 1. `--all` checks
every stream that has ever recorded a file (`events_v1`, `poller_v1`, `events_v2`,
`events_v3` today): each read part of the folder, so checking one alone would report the
others' files as "not processed yet".

**How fast is it?**

```bash
MSYS_NO_PATHCONV=1 docker compose exec -T spark python3 /opt/kloudkart/jobs/canary.py
MSYS_NO_PATHCONV=1 docker compose exec -T spark python3 /opt/kloudkart/jobs/latency.py events_v3 <since> <until>
```

The canary drops an empty file (a header, no events) and times how long it takes to show up
in the database. The latency report gives the median, 95th percentile and worst time for
every file in a time window (UTC, for example `2026-12-20T06:41:00Z`).

## 3. Healthy or stuck?

| Sign | Healthy | Stuck or dead |
|---|---|---|
| Log | A `batch N` line every few seconds while files arrive. No lines while the feed is quiet: that is fine. | No new `batch` line for over a minute while files keep landing. Or a `Traceback`/`ERROR` at the end. |
| Landing folder | Only the files of the last batch, plus files that landed in the last few seconds. | Files older than 30 seconds pile up. |
| Process | `pgrep` shows two lines. | `pgrep` shows nothing. |
| Canary | Queryable in a few seconds (3.5 s measured on 2 CPUs, 4 GB). | Gives up after 120 s. |

**One trap:** Spark moves a batch's files to the archive only when the **next** batch starts.
So after the feed stops, the last batch's files (up to 50) stay in `landing/` even though
they are done. Check with:

```bash
docker compose exec -T db psql -U kloudkart -d kloudkart -c \
  "SELECT count(*) FROM processed_files WHERE file_name = 'events_000123_20261220T064216.csv'"
```

A file listed there is done. The freshness alert already knows this, so it does not fire on
those files.

## 4. The freshness alert fired

An email `[FIRING] live shopper data is 45 s behind (events_v3)` reaches the data on-call
inbox (Mailpit, <http://localhost:8025>, in this setup). It means a landed file has waited more than 30
seconds on two checks in a row. **Who acts:** the data engineer on call. Nana's team only
needs to hear about it if it lasts more than 15 minutes (the first reminder email).

Do these in order and stop at the first that explains it:

1. **Is the job running?** `pgrep` as above. If not, it crashed or was killed: go to drill 1,
   section 5.
2. **Is it stuck on one batch?** Look at the end of the log. A batch that keeps failing
   prints the same error on every attempt. Copy the error into the incident notes. Do
   **not** delete the checkpoint or the file.
3. **Is it just slow?** If batch lines keep coming but each takes long, the feed is bigger
   than the machine (see `docs/load_test.md` for where that happens). Lower the pressure:
   nothing to do for a short burst; for a long one, raise `MAX_FILES_PER_TRIGGER` only after
   reading the load test.
4. **Is the database up?** `docker compose ps` should show the `db` container as healthy.
5. **Is the disk full?** `df -h` in Git Bash. Below about 1 GB free on C:, Docker fails with
   "input/output error". Free space first, then restart Docker Desktop.

The alert clears by itself, with one `[RESOLVED]` email, once two checks in a row are
under 30 seconds.

**Is the alert itself running?** It is the `freshness_alert` service
(`docker compose --profile alerts up -d`, defined in `docker-compose.override.yml`).
`docker compose ps freshness_alert` should say `Up`, and `docker compose logs --tail 3
freshness_alert` should show a `lag ... s` line from the last 10 seconds. Docker restarts it
by itself after a crash; after `docker kill` or `docker compose stop` it stays down until it
is started again. After any restart it begins with no alert firing.

**Two `[FIRING]` emails with no `[RESOLVED]` between them** mean the alert restarted while
the feed was late: it forgot it was firing. Treat it as one incident. Check
`docker compose logs freshness_alert` for a `Traceback` and copy it into the incident notes.
(Added after the unannounced drill of 20 Dec 2026, which found exactly this:
`docs/postmortem.md`, addendum 2.)

## 5. Drill 1: the job was killed in the middle of a batch

**What is safe:** everything. A batch is one database transaction. If the job died before
the commit, PostgreSQL threw the half-written batch away. If it died after the commit, the
database has recorded that batch number as applied. Either way, Spark knows the batch
started but did not finish, and runs it again with the same files on the next start.

1. **Confirm it is dead:** `pgrep` shows nothing. Note the time.
2. **Do not touch the checkpoint, the landing folder or any table.**
3. **Find the batch that was in flight.** In the log, the last
   `MicroBatchExecution: Committed offsets for batch N` line with no
   `events_v3 batch N:` line after it is the batch that was cut off. Check the database:

   ```bash
   docker compose exec -T db psql -U kloudkart -d kloudkart -c \
     "SELECT batch_id, line_count, started_at FROM processed_batches
      WHERE stream_name = 'events_v3' ORDER BY batch_id DESC LIMIT 3"
   ```

   If batch N is listed, its transaction committed before the kill. If not, it was rolled
   back.
4. **Start the job** with the same command as in section 2. Do not change `STREAM_NAME`.
5. **Watch the log.** Batch N runs again first. If it was committed before, the log says
   `events_v3 batch N was applied before, so it is skipped`. If not, it is written normally.
6. **Prove it.** Once the feed is quiet, run `reconcile.py --all`. It must print
   `balanced`: every line on disk is in exactly one place, events = written, quarantine =
   quarantined, and every scoreboard cell matches a fresh count of `events`.
7. Write the post-mortem (`docs/postmortem.md`).

**Never delete the checkpoint to "fix" a crash.** The job refuses to start if the database
has batches for a stream whose checkpoint is missing (see section 7 for why).

## 6. Drill 2: a scoreboard change the checkpoint cannot absorb

The scoreboard rule lives in one file, `jobs/kloudkart/scoreboard.py`: the counting query
(`COUNTS`), its key (`KEY`), its measures (`MEASURES`) and the live table's name
(`DEFAULT_TABLE`). The live job, the rebuild and the reconciliation all use it.

The safe way is a **new stream with a new checkpoint and a new table**, while the old ones
stay untouched as the record of the day so far. Below, "old" is the stream running now
(`events_v3`, table `scoreboard_v3`) and "new" is the next one (`events_v4`,
`scoreboard_v4`).

1. **Prepare the change while the old job keeps running.** The job loads its code once, at
   start, so editing files does not disturb it. Preparing first keeps the gap in the
   scoreboard short.
   - Add the new table as `jobs/sql/004_scoreboard_v4.sql` (`CREATE TABLE IF NOT EXISTS
     scoreboard_v4 (...)` in the new shape), and move the view file one number up, to
     `005_cart_to_purchase.sql` (`git mv`). Every file in `jobs/sql/` except
     `*_queries.sql` runs in name order on start, and the view reads the new table, so the
     view file must come last. Keep the numbers without gaps.
   - In `jobs/kloudkart/scoreboard.py`, change `COUNTS`, `KEY`, `MEASURES`, and
     `DEFAULT_TABLE` to `scoreboard_v4`. In `jobs/kloudkart/settings.py`, change the default
     `STREAM_NAME` to `events_v4`. A plain start then uses the new names, and nobody has
     to remember an `-e` flag.
   - Point the view (`005_cart_to_purchase.sql` after the move) and Nana's queries (`002_queries.sql`) at
     the new table.
   - Run the checks (`pre-commit run --all-files`) and the container tests (README).
2. **Stop the old job cleanly** (section 2, stop file, with the old name). Wait for the log
   line. Then note the last batch, the switch time and the old table's totals:

   ```bash
   docker compose exec -T db psql -U kloudkart -d kloudkart -c \
     "SELECT max(batch_id), max(committed_at) FROM processed_files WHERE stream_name = 'events_v3'" -c \
     "SELECT sum(view_count), sum(cart_add_count), sum(purchase_count), max(updated_at) FROM scoreboard_v3"
   ```

3. **Keep the old checkpoint.** Move it aside, do not delete it:

   ```bash
   docker compose exec spark mv /opt/kloudkart/checkpoints/events_v3 \
     /opt/kloudkart/checkpoints/events_v3_retired_<yyyymmdd>
   ```

4. **Fill the new table for the day so far,** in one transaction, from `events`:

   ```bash
   MSYS_NO_PATHCONV=1 docker compose exec -T spark python3 /opt/kloudkart/jobs/rebuild_scoreboard.py
   ```

   It creates the new table, holds new batches off while it runs, checks itself against a
   fresh count, and prints the row count and totals. If the check fails, it rolls
   everything back. The totals that both rules share (views, cart adds, purchases) must
   equal the old table's totals from step 2.
5. **Start the job** with the plain command from section 2 (log to
   `logs/stream_events_v4.log`). It reads the files still in `landing/`. If the old
   stream's last files were not archived yet, they are read again. That is safe: those
   events are already stored, so they come out as duplicates and move nothing. Expect the
   first batch to be large: it holds every file that landed during the switch.
6. **Prove the switch counted nothing twice and skipped nothing,** once the feed is quiet:

   ```bash
   MSYS_NO_PATHCONV=1 docker compose exec -T spark python3 /opt/kloudkart/jobs/reconcile.py --all
   ```

   It must print `balanced`: every file on disk is recorded by some stream, the lines add
   up across all of them, and every new scoreboard cell equals a fresh count of `events`.
   Then check that the old table did not move after the switch, and that no file recorded
   by two streams had its events written twice:

   ```bash
   docker compose exec -T db psql -U kloudkart -d kloudkart -c \
     "SELECT sum(view_count), sum(cart_add_count), sum(purchase_count), max(updated_at) FROM scoreboard_v3" -c \
     "SELECT count(*) FROM (SELECT file_name FROM processed_files GROUP BY 1
      HAVING count(*) > 1 AND sum(written_count) > max(written_count)) AS twice"
   ```

   The first must match step 2; the second must be 0.
7. **Delete nothing yet.** The retired checkpoint and the old table stay until the day's
   numbers are signed off.

Drill 2 was done on 20 Dec 2026 on a live feed (`events_v2` to `events_v3`, adding device
and units purchased): [evidence/drill2_live.md](evidence/drill2_live.md). An earlier
rehearsal without a rule change is in
[evidence/drill2_rehearsal.md](evidence/drill2_rehearsal.md).

## 7. When is it safe to delete a checkpoint?

**Almost never, and never to fix a crash.**

- A checkpoint is the job's memory of which files it has read. The database knows which
  batches and events it stored. The two must agree.
- **Deleting a checkpoint, or restoring an old copy of it, and starting again with the same
  stream name is dangerous.** Spark would number its batches from where that copy ends.
  The database has already claimed those numbers for that stream, so it would treat every
  new batch as "applied before" and skip it, and the new files would be archived unread.
  The job refuses to start in this case (`the database has claimed batch N, but the
  checkpoint ... only reaches batch M`). The fix is the real checkpoint, or a new stream
  name (section 6). Never edit `processed_batches` to make the message go away.
- **Safe:** delete a checkpoint only when its stream name is retired: a newer stream has
  taken over (drill 2), the reconciliation across both streams is `balanced`, and the day's
  numbers are signed off. Moving it aside (`mv`) is always safe; deleting is the last step.

## 8. Never

- Never delete or edit a file in `landing/` or `landing/_archive/`. Archive, never delete.
- Never use `docker compose down -v`: `-v` deletes the database.
- Never put a password anywhere but `.env`, and never print `.env`.
- Never raise the Spark container above 2 CPUs and 4 GB to make a number look better.

## 9. Running on the topic instead of the folder (the stretch)

Written after the stretch run on 20 Dec 2026, from what that run showed; the drills above
were written before their runs. Use it only if the shop has decided to swap (ADR 06). The
job, the tables and every check are the same; these are the differences.

1. **Start:** the broker, then the job with `-e STREAM_NAME=kafka_v1`: a stream whose name
   starts with `kafka_` reads the topic. Commands are in the README, "Reading a queue
   instead of the folder".
2. **Stop:** `docker compose exec spark touch /opt/kloudkart/checkpoints/kafka_v1.stop`.
3. **Reconcile:** `reconcile_topic.py --all` with `spark-submit` and `--driver-memory 1g`,
   so it fits beside the running job inside the container's 4 GB. `reconcile.py` refuses a
   topic stream and says so.
4. **Killed mid-batch:** exactly as drill 1. Proven on 20 Dec: batch 24 was planned, not
   written, and applied once after the restart (`docs/evidence/runs_20261220/kafka/`).
5. **Before any planned stop longer than a few days, raise the topic's retention** above
   the planned downtime:
   `docker compose exec redpanda rpk topic alter-config shopper-events --set retention.ms=<ms>`.
   The default is 7 days. A job that comes back after its messages were deleted stops with
   a data-loss error, on purpose: the events are gone from the broker, and the gap has to
   be written up, not skipped.
6. **Checkpoint lost:** there is no consumer group on the broker to fall back on, but every
   batch also records where it ended, per partition, in the table `topic_offsets`, in the
   same transaction as its rows. Start a new stream name, as in drill 2, and tell it to
   start there: add `-e STREAM_NAME=kafka_v2 -e RESUME_FROM=kafka_v1` to the start
   command.
   - Stop the old stream first, if it still runs. Two streams reading at once would read
     the same messages twice.
   - The job logs `RESUME_FROM=kafka_v1: a new checkpoint starts at {...}`, and the new
     stream's start appears in `topic_offsets` at once, as batch -1.
   - `RESUME_FROM` counts only while the new checkpoint is empty. Later restarts carry on
     from the new stream's own checkpoint, so leaving it set does no harm.
   - Check with `reconcile_topic.py --all`. It counts the old and the new stream together:
     a feed batch split between them adds up, and a batch read twice shows up as double.
   - Without `RESUME_FROM`, the new stream re-reads every message the broker still keeps.
     The business key turns them into duplicates: safe, but slow.
7. **The freshness alert on a topic stream:** the alert service watches one stream, so start
   a second one for the topic stream, with its database:
   `docker compose run -d --rm --no-deps --name alert_kafka_v2 -e STREAM_NAME=kafka_v2 -e PGDATABASE=kloudkart_kafka freshness_alert`.
   It measures how long ago the oldest message the stream has not read was sent, from the
   stream's position in `topic_offsets`. It joins no consumer group and commits nothing, so
   it never moves the stream's position. Section 4 applies unchanged. Stop it with
   `docker stop alert_kafka_v2`.

Items 6 and 7 were rewritten on 20 Dec 2026, once each batch kept its position in the
database (ADR 06), and were then proven on a live feed
(`docs/evidence/runs_20261220/kafka_resume/`).

