# ADR 0005: Where the landing folder and checkpoint live, and how often the job runs

- **Status:** accepted, 20 Dec 2026, after measuring both places on the same feed.
- **Decision owner:** the data engineer on the Kloud Kart live feed.

## Context

The project folder is inside **OneDrive** on a Windows laptop. Docker Desktop shares it
with the Spark container through a file-sharing link, which is slow for small files. The
job touches two kinds of folders:

- the **landing folder**: few files at a time (processed files are archived), listed every
  5 seconds;
- the **checkpoint**: Spark writes 3 to 6 small files per batch and keeps the last 100
  batches, so its folders hold about 200 files each, and it lists them on every restart and
  when it clears old files.

The generator, as shipped, runs on the laptop and writes into `./landing`.

## What we measured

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

## Decision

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

## Alternatives considered

| Option | Why not |
|---|---|
| Everything on the shared folder (the default) | Measured above: p95 doubles, and every restart costs over a minute of freshness, which is more than the 30-second promise on its own. |
| Landing folder on a volume too | The generator would have to run inside Docker, and the feed files could only be read with `docker compose exec`. Listing the landing folder was already fast, so there was nothing to gain. |
| `cleanSource=delete` | The feed files are the evidence for every reconciliation. Never. |
| No archiving | The landing folder would grow by about 1,200 files an hour, and Spark lists it every 5 seconds. |
| A 1-second trigger | More batches, each with fixed costs, for little gain: the median is already 3.3 s, well under 30 s. |
| `local[*]` | The container has 2 CPUs but sees 6. Spark would plan for 6 and fight over 2. |

## Consequences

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
