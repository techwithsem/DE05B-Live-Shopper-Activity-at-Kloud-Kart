# ADR 04: The landing folder, the checkpoint and the trigger, and how a checkpoint is retired

- **Status:** accepted, 20 Dec 2026. Part 1 was decided after measuring both places on the
  same feed. Part 2 was used in drill 2 on a live feed
  ([evidence/drill2_live.md](../evidence/drill2_live.md)).
- **Decision owner:** the data engineer on the Kloud Kart live feed.

This record holds the two decisions about the checkpoint's life: where it lives and how
often the job runs (part 1), and what happens to it when the scoreboard rule changes
(part 2).

## Part 1: where the landing folder and checkpoint live, and how often the job runs

### Context

The project folder is inside **OneDrive** on a Windows laptop. Docker Desktop shares it
with the Spark container through a file-sharing link, which is slow for small files. The
job touches two kinds of folders:

- the **landing folder**: few files at a time (processed files are archived), listed every
  5 seconds;
- the **checkpoint**: Spark writes 3 to 6 small files per batch and keeps the last 100
  batches, so its folders hold about 200 files each, and it lists them on every restart and
  when it clears old files.

The generator, as shipped, runs on the laptop and writes into `./landing`.

### What we measured

Same 10-minute normal feed (200 files, 15,639 rows, same seed), same Spark container
(2 CPUs, 4 GB, `local[2]`), only the checkpoint's place changed. Numbers from
`latency.py` and Spark's progress log (`latestOffset` is the time Spark spends finding new
files each batch).

| Checkpoint on | Median | p95 | Worst | Listing time per batch (median) | Restart: command to stream resumed |
|---|---|---|---|---|---|
| OneDrive shared folder | 4.3 s | 10.6 s | 13.0 s | 0.28 s for batches 0-99, **3.9 s** for batches 100-136 | **98 s** (after the kill test: 06:57:33 to 06:59:11) |
| Docker volume `spark_checkpoints` | **3.3 s** | **5.5 s** | **8.1 s** | **0.13 s**, steady over 121 batches | **16 s** and **20 s** (two restarts: 07:02:22 to 07:02:38, 07:16:44 to 07:17:04) |

Direct timing inside the container: reading the details of 202 checkpoint files took 1.1 to
1.4 s on the shared folder, and 0.0016 s on the volume. The slowdown on the shared folder
began between batch 100 (0.24 s) and batch 110 (2.3 s): that is when Spark starts clearing
checkpoint files older than 100 batches, which means listing the folders every batch.

The landing folder itself was not the problem: listing it took 3 ms, because archived files
leave it.

### Decision

1. **The checkpoint lives on a Docker volume** (`CHECKPOINT_DIR=spark_checkpoints` in `.env`).
   It was moved by stopping the job cleanly, copying the checkpoint into the volume
   (612 files, same checksum), and restarting with the same stream name. The old copy is kept,
   renamed `checkpoints/events_v1_old_copy_moved_to_volume_20261220`.
2. **The landing folder stays the shared folder** `./landing`, so the generator runs as
   shipped and the feed files stay visible on the laptop as evidence.
3. **Processed files are archived, never deleted** (`cleanSource=archive`) to
   `landing/_archive/`. Spark refuses an archive folder its source path could match, and
   `landing/_archive` sits under `landing/`. The job therefore watches the file pattern
   `landing/{events,canary}_*.csv`, not the folder, so it never sees the archive. (The first
   start failed on exactly this check before any batch ran.)
4. **A batch every 5 seconds, at most 50 files per batch** (`TRIGGER_SECONDS=5`,
   `MAX_FILES_PER_TRIGGER=50`), on `local[2]`, matching the container's 2 CPUs.

### Alternatives considered

| Option | Why not |
|---|---|
| Everything on the shared folder (the default) | Measured above: p95 doubles, and every restart costs over a minute of freshness, which is more than the 30-second promise on its own. |
| Landing folder on a volume too | The generator would have to run inside Docker, and the feed files could only be read with `docker compose exec`. Listing the landing folder was already fast, so there was nothing to gain. |
| `cleanSource=delete` | The feed files are the evidence for every reconciliation. Never. |
| No archiving | The landing folder would grow by about 1,200 files an hour, and Spark lists it every 5 seconds. |
| A 1-second trigger | More batches, each with fixed costs, for little gain: the median is already 3.3 s, well under 30 s. |
| `local[*]` | The container has 2 CPUs but sees 6. Spark would plan for 6 and fight over 2. |

### Consequences

- **Good:** p95 5.5 s and worst 8.1 s on today's feed, and a restart costs 16 to 20 seconds of
  freshness instead of 98.
- **Cost:** the checkpoint is no longer visible as a folder in the project. It is read
  with `docker compose exec spark ls /opt/kloudkart/checkpoints/events_v1`. The runbook
  says so.
- **Cost:** `docker compose down -v` would now delete the checkpoint as well as the
  database. The runbook already forbids `-v`.
- **Cost:** the last batch's files stay in `landing/` until the next batch starts, because
  Spark archives a batch's files when it plans the next one. The freshness alert and
  `reconcile.py` check `processed_files`, so they are not fooled by this.
- **Cost if wrong:** if the volume is lost, the job refuses to start (the database has claims
  the checkpoint does not), and recovery is a new stream name (runbook, section 6). No
  data is lost or doubled either way.

## Part 2: retiring a checkpoint when the scoreboard rule changes (drill 2)

### Context

The scoreboard is the table Nana's team watches. Its rule (what one row means, and what it
counts) lives in one place, `jobs/kloudkart/scoreboard.py`. Drill 2 changed that rule while
the feed was running:

- **before:** one row per minute and category, with views, cart adds and purchases;
- **after:** one row per minute, category **and device**, with **units purchased** added.

The old table cannot hold the new rows: its key has no device column. Whatever we do, the
new table needs the day's history, or Nana's numbers would restart from zero at the switch.

One fact shapes the options. In this design the scoreboard is **not** kept in Spark's
checkpoint. The job counts in PostgreSQL, inside the batch transaction (ADR 02). The
checkpoint only records which files each batch read. So a rule change does not corrupt the
checkpoint, as it would with a Spark windowed aggregation (ADR 03). The checkpoint still
"cannot absorb" the change in another sense: everything it has counted went into the old
table, with the old rule.

### Decision

**A new stream name, a new checkpoint and a new table, with history rebuilt from `events`.**

1. Prepare the new rule and the new table while the old job keeps running.
2. Stop the old job cleanly, between batches (stop file).
3. Move the old checkpoint aside, without deleting it.
4. Fill the new table from every stored event, in one transaction that blocks new batches
   while it runs and checks its own result (`rebuild_scoreboard.py`).
5. Start the job under the new stream name. If the old stream's last files were not
   archived yet, the new stream reads them again. That is safe: the rows are already stored,
   so they come out as duplicates. In the rehearsal one such file was re-read; in the live
   drill none was.
6. Prove it with `reconcile.py --all`, then check that the old table stopped moving.

The step-by-step version is section 6 of the runbook.

### Alternatives considered

| Option | Why not |
|---|---|
| **Keep the same stream and checkpoint, swap the table and restart** | It would work here, because the checkpoint holds no counts. Rejected for two reasons. (1) Rollback: the old checkpoint keeps moving forward, so going back to the old rule means rebuilding the old table too. With a retired checkpoint, the old job can restart exactly where it stopped. (2) Audit: `processed_files` says which stream, and so which rule, counted each file. One stream name across two rules hides the switch. |
| **Change the old table in place** (`ALTER TABLE` to add device, then recount) | Nana's dashboard would read a half-changed table during the recount, and the old numbers would be gone. The old table is the record of what she saw before the switch. |
| **Delete the checkpoint and restart under the same name** | Spark would number its batches from 0 again. The database has already claimed those numbers for that stream, so every new batch would be skipped as "applied before", and its files archived unread. The job refuses to start in this case (runbook, section 7). |
| **No scoreboard table: a view over `events`** | It is always right and never needs a rebuild, but every refresh scans the day's events: about a million rows on 20 Dec. The brief asks for a table that is updated every minute. |
| **Run old and new streams side by side** | Two jobs on 2 CPUs would slow both (the load test shows where one job falls behind, ADR 01), and both would read the same files. |

### Consequences

- **Good:** nothing is counted twice and nothing is skipped. That was proven on the live
  run by a balanced `reconcile.py --all`. Of the 87 files recorded by two streams (all
  from earlier work: the load tests and the rehearsal), none had its events written twice.
- **Good:** the old table and the retired checkpoint stay as they were at the switch. The
  checks confirmed it: `scoreboard_v2` held 1,000,784 / 156,676 / 35,044 (views, cart
  adds, purchases) before the switch and after it.
- **Cost: a gap in the scoreboard.** Measured on 20 Dec (Spark container 2 CPUs, 4 GB): 4
  min 50 s from the old stream's last commit (14:54:04) to the new stream's first
  (14:58:54). From the notes and logs:
  - moving the checkpoint aside and noting the totals: 33 s;
  - the rebuild: 53 s, while the feed ran, over about 1.2 million events;
  - the new job's start, up to its "started" log line: 1 min 51 s;
  - its first batch, 50 files that had landed during the switch: 1 min 26 s.

  The clean stop itself took 10 s, but the old job committed its last batch during those
  10 s, so it is not part of the gap. Files kept landing throughout, and all of them were
  processed once the new stream caught up, at about 15:00:03: from then on, batches were
  back to one or two files. Restarts on the Docker volume took 16 to 20 s earlier the same
  day (part 1). Why this start took 1 min 51 s was not investigated. **Follow-up:**
  time the start on its own. It is the largest part of the gap.
- **Cost:** the freshness alert would fire during a switch that long. It was not running
  during the drill. A real switch should be announced to the on-call person first.
- **Cost:** checking one stream alone is no longer enough, because several streams share
  the folder. `reconcile.py --all` was added for that reason.
- **Cost if wrong:** if the rebuild were wrong, Nana would see wrong history for the whole
  day. The rebuild checks every cell against a fresh count before it commits and rolls
  back otherwise. The worst case is a longer gap, not a wrong number.
