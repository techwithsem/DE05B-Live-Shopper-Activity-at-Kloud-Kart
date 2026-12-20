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
- the per-minute counts go to `scoreboard`;
- every file gets a line in `processed_files`, with the time it became queryable.

Done files move to `landing/_archive/`. They are never deleted: they are the evidence.

The job remembers where it is in a **checkpoint** folder, `/opt/kloudkart/checkpoints/events_v1`
inside the `spark` container. That folder lives on a Docker volume (`spark_checkpoints`,
set by `CHECKPOINT_DIR=spark_checkpoints` in `.env`), not in the project folder: on the
OneDrive project folder every restart took over a minute (ADR 0005). Look at it with
`docker compose exec spark ls /opt/kloudkart/checkpoints/events_v1`. The database also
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
  >> logs/stream_events_v1.log 2>&1
```

`--master "local[2]"` matters: the container has 2 CPUs, and Spark would otherwise plan for
the whole laptop.

**Stop the job cleanly** (between two batches, never in the middle of one):

```bash
docker compose exec spark touch /opt/kloudkart/checkpoints/events_v1.stop
```

Within a few seconds the log says `stop file found: stopping events_v1 between batches` and
the job ends. The job removes the stop file itself.

**Is it running?**

```bash
docker compose exec spark pgrep -af stream_events.py
```

Two lines (a Java one and a Python one) mean it is running. Nothing means it is not.
The Spark UI at <http://localhost:4040> also answers only while the job runs.

**What did it do last?**

```bash
tail -5 logs/stream_events_v1.log
```

A healthy line looks like
`INFO events_v1 batch 17: 8007 lines, {'duplicate': 7868, 'header': 44, 'quarantined': 95}`.

**Is everything accounted for?** Run this when the feed is quiet. While files are still
arriving, the newest few always show as "not processed yet".

```bash
MSYS_NO_PATHCONV=1 docker compose exec -T spark python3 /opt/kloudkart/jobs/reconcile.py events_v1
```

It ends with `balanced`, or lists every difference and exits with code 1.

**How fast is it?**

```bash
MSYS_NO_PATHCONV=1 docker compose exec -T spark python3 /opt/kloudkart/jobs/canary.py
MSYS_NO_PATHCONV=1 docker compose exec -T spark python3 /opt/kloudkart/jobs/latency.py events_v1 <since> <until>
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

An email `[FIRING] live shopper data is 45 s behind (events_v1)` reaches the data on-call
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

## 5. Drill 1: the job was killed in the middle of a batch

**What is safe:** everything. A batch is one database transaction. If the job died before
the commit, PostgreSQL threw the half-written batch away. If it died after the commit, the
database has recorded that batch number as applied. Either way, Spark knows the batch
started but did not finish, and runs it again with the same files on the next start.

1. **Confirm it is dead:** `pgrep` shows nothing. Note the time.
2. **Do not touch the checkpoint, the landing folder or any table.**
3. **Find the batch that was in flight.** In the log, the last
   `MicroBatchExecution: Committed offsets for batch N` line with no
   `events_v1 batch N:` line after it is the batch that was cut off. Check the database:

   ```bash
   docker compose exec -T db psql -U kloudkart -d kloudkart -c \
     "SELECT batch_id, line_count, started_at FROM processed_batches
      WHERE stream_name = 'events_v1' ORDER BY batch_id DESC LIMIT 3"
   ```

   If batch N is listed, its transaction committed before the kill. If not, it was rolled
   back.
4. **Start the job** with the same command as in section 2. Do not change `STREAM_NAME`.
5. **Watch the log.** Batch N runs again first. If it was committed before, the log says
   `events_v1 batch N was applied before, so it is skipped`. If not, it is written normally.
6. **Prove it.** Once the feed is quiet, run `reconcile.py events_v1`. It must print
   `balanced`: every line on disk is in exactly one place, events = written, quarantine =
   quarantined, and every scoreboard cell matches a fresh count of `events`.
7. Write the post-mortem (`docs/postmortem.md`).

**Never delete the checkpoint to "fix" a crash.** The job refuses to start if the database
has batches for a stream whose checkpoint is missing (see section 7 for why).

## 6. Drill 2: a scoreboard change the checkpoint cannot absorb

The scoreboard rule lives in one file, `jobs/kloudkart/scoreboard.py`: the counting query
(`COUNTS`), its key (`KEY`) and its measures (`MEASURES`). The live job, the rebuild and the
reconciliation all use it.

The safe way is a **new stream with a new checkpoint and a new table**, while the old ones
stay untouched as the record of the day so far.

1. **Stop the job cleanly** (section 2, stop file). Wait for the log line. Then note the
   last batch and the switch time:

   ```bash
   docker compose exec -T db psql -U kloudkart -d kloudkart -c \
     "SELECT max(batch_id), max(committed_at) FROM processed_files WHERE stream_name = 'events_v1'"
   ```

2. **Keep the old checkpoint.** Move it aside, do not delete it:

   ```bash
   docker compose exec spark mv /opt/kloudkart/checkpoints/events_v1 \
     /opt/kloudkart/checkpoints/events_v1_retired_<yyyymmdd>
   ```

3. **Make the change.**
   - Add `jobs/sql/004_scoreboard_v2.sql` with `CREATE TABLE IF NOT EXISTS
     scoreboard_v2 (...)` in the new shape. The job runs every file in `jobs/sql/` on start
     (except `002_queries.sql`), so it creates the table.
   - Change `COUNTS`, `KEY` and `MEASURES` in `jobs/kloudkart/scoreboard.py`.
   - Run the checks (`pre-commit run --all-files`) and the container tests.
4. **Fill the new table for the day so far,** in one transaction, from `events`:

   ```bash
   MSYS_NO_PATHCONV=1 docker compose exec -T -e SCOREBOARD_TABLE=scoreboard_v2 spark \
     python3 /opt/kloudkart/jobs/rebuild_scoreboard.py
   ```

   It holds new batches off while it runs, checks itself against a fresh count, and prints
   the row count and totals. If the check fails, it rolls everything back.
5. **Start the job as a new stream:**

   ```bash
   MSYS_NO_PATHCONV=1 docker compose exec -T -e STREAM_NAME=events_v2 \
     -e SCOREBOARD_TABLE=scoreboard_v2 spark spark-submit --master "local[2]" \
     --conf spark.ui.showConsoleProgress=false /opt/kloudkart/jobs/stream_events.py \
     >> logs/stream_events_v2.log 2>&1
   ```

   It reads the files still in `landing/`, including the last v1 batch's files that were not
   archived yet. That is safe: those events are already stored, so they come out as
   duplicates and move nothing.
6. **Prove the switch counted nothing twice and skipped nothing:**

   ```bash
   MSYS_NO_PATHCONV=1 docker compose exec -T -e SCOREBOARD_TABLE=scoreboard_v2 spark \
     python3 /opt/kloudkart/jobs/reconcile.py events_v1 events_v2
   ```

   It must print `balanced`: every file on disk is recorded by v1 or v2, the lines add up
   across both, and every `scoreboard_v2` cell equals a fresh count of `events`. Also check
   that `scoreboard` (v1) did not move after the switch time.

   **Name every stream that has recorded files.** If another writer (for example the
   baseline poller, `poller_v1`) processed files from the same folder, add its name too, or
   its files show up as "not processed yet". List them first:

   ```bash
   docker compose exec -T db psql -U kloudkart -d kloudkart -c \
     "SELECT stream_name, count(*) FROM processed_files GROUP BY 1"
   ```
7. **Delete nothing yet.** The retired checkpoint and the old table stay until the day's
   numbers are signed off.
8. **From now on, start the job as `events_v2`** (the command in step 5). A plain start
   uses the default name `events_v1`, whose checkpoint has been moved aside. The job
   refuses that start on purpose: the database has batches for `events_v1` that the empty
   checkpoint does not know about (see section 7).

A rehearsal of this drill, with its timings and the full reconciliation, is in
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
