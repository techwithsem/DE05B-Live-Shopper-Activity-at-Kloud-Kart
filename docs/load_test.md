# Load test: how far does each design keep the 30-second promise?

Raw outputs of every run quoted here: `docs/evidence/runs_20261220/`.

## Set-up (every number below)

| Part | Size |
|---|---|
| Laptop | Intel Core i5-8265U (4 cores, 8 threads), 15.8 GB RAM, Windows 11, on the charger |
| Docker Desktop VM | 6 CPUs, 9.7 GB |
| **Design under test** | its own container, **pinned to 2 CPUs and 4 GB** (the same limits for both designs) |
| PostgreSQL 16 | its own container, not pinned (the same for both designs) |
| Generator | the course's `event_generator.py --rate <n>`, on the laptop, writing to `./landing` |
| Checkpoint (Spark) | Docker volume (ADR 0005) |

- **Repeatable:** each step is one command, `python tools/load_test.py <stream> <container>
  <rate> 3 [--flash-sale]`. It drives the generator for 3 minutes, waits 30 s, then prints the rate
  achieved (from the generator), latency for the step's window (`jobs/latency.py`), and the
  container's CPU and memory, sampled every 5 s with `docker stats`. The steps below were
  run with an earlier shell version of the same tool (`tools/load_test.sh`). It was
  replaced by the Python version afterwards. The steps are the same; that version has not
  been used for a measurement yet.
- **CPU** is in CPUs: 2.00 means both of the container's CPUs were fully used. A peak just
  above 2.00 is a sampling artefact of `docker stats`.
- **Latency** is per file, landed to queryable. Where a step left a backlog, latency was
  measured again after the backlog cleared, so no file is left out.
- **Today's rates** were measured first, from the generator's own count on run 1: normal
  26.2 events per second, flash sale 58.7. Triple is 79; triple plus a flash sale is 176.

## Spark Structured Streaming (`stream_events.py`, `local[2]`, a batch every 5 s, 50 files per batch)

| Step | Rate asked | Rate achieved | Files | Median | p95 | Worst | Files over 30 s | CPU mean / peak | Memory peak |
|---|---|---|---|---|---|---|---|---|---|
| Today | 26 | 26 | 60 | 3.3 s | 6.0 s | 6.5 s | 0 | 0.35 / 1.57 | 1,340 MiB |
| Flash sale | 59 | 59 | 56 | 3.6 s | 5.7 s | 6.3 s | 0 | 0.23 / 1.44 | 1,385 MiB |
| Triple | 79 | 79 | 183 | 4.2 s | 6.9 s | 8.8 s | 0 | 0.22 / 1.11 | 1,399 MiB |
| Triple + flash sale | 176 | 176 | 180 | 3.4 s | 5.6 s | 6.7 s | 0 | 0.20 / 0.95 | 1,396 MiB |
| 400 | 400 | 400 | 900 | 16.5 s | 26.2 s | 32.5 s | **13** (1.4%) | 0.72 / 2.21 | 1,135 MiB |
| 800 | 800 | 800 | 1,781 | 35.7 s | 53.1 s | 57.0 s | **1,127** | 1.05 / 2.02 | 1,154 MiB |
| 800, 200 files per batch | 800 | 800 | 1,781 | 58.1 s | 73.7 s | 78.7 s | **1,715** | 1.36 / 2.06 | 1,393 MiB |

What the numbers say:

- **Up to 176 events per second** (triple a flash sale), the worst file waited 8.8 s and the
  CPUs were mostly idle (0.20 to 0.35 of 2 on average). Batches were small and finished well
  inside their 5 seconds.
- **At 400 per second** it starts to slip: 13 of 900 files went over 30 s. Spark's own timing
  shows a batch taking 7.3 s (median): 2.4 s finding new files in the shared landing folder,
  1.0 s preparing the batch, and 3.8 s reading the files and writing them to PostgreSQL
  (Spark reads the rows only when the batch writer collects them). A batch every 5 s cannot
  keep that up.
- **At 800 per second** it breaks. With 50 files per batch, every batch was full, which caps
  the job at about 10 files a second; the generator delivered 9.9. Raising the cap to 200
  files let it keep up in volume (the backlog cleared 53 s after the feed stopped), but each
  17,000-line batch took about 16 s, so files waited longer (median 58 s). **On 2 CPUs,
  800 events per second does not fit in 30 seconds with either setting.**
- **The generator was never the limit:** it achieved the asked rate at every step.
- **Breaking point: between 176 and 400 events per second** for "every file within 30 s";
  about 400 for "almost every file".

## The plain-Python poller (`baseline_poller.py`, same cleaning rules, same SQL)

One Python process: list the folder, read new files with the `csv` module, clean them with
the plain-Python twin of the Spark cleaner (a container test proves both give the same rows),
and write them with **the same** batch writer and SQL. It goes again at once after a full
round of 50 files, and otherwise every 5 s.

| Step | Rate asked | Rate achieved | Files | Median | p95 | Worst | Files over 30 s | CPU mean / peak | Memory peak |
|---|---|---|---|---|---|---|---|---|---|
| Today | 26 | 26 | 60 | 2.4 s | 4.8 s | 5.0 s | 0 | 0.01 / 0.06 | 25 MiB |
| Flash sale | 59 | 59 | 56 | 2.6 s | 4.8 s | 5.1 s | 0 | 0.00 / 0.05 | 25 MiB |
| Triple | 79 | 79 | 183 | 2.7 s | 4.9 s | 5.3 s | 0 | 0.03 / 0.12 | 25 MiB |
| Triple + flash sale | 176 | 176 | 180 | 2.7 s | 5.0 s | 5.7 s | 0 | 0.01 / 0.08 | 25 MiB |
| 400 | 400 | 400 | 900 | 3.3 s | 5.5 s | 7.6 s | 0 | 0.06 / 0.28 | 26 MiB |
| 800 | 800 | 800 | 1,781 | 3.5 s | 6.1 s | 7.6 s | 0 | 0.10 / 0.64 | 26 MiB |
| 1,600 | 1,600 | 1,600 | 3,569 | 4.3 s | 6.3 s | 7.4 s | 0 | 0.36 / 0.72 | 28 MiB |

- **It did not break.** At 1,600 events per second (61 times today's rate) the worst file
  waited 7.4 s, and the container used 0.36 of its 2 CPUs on average.
- **The generator did not break either:** it achieved 1,600 per second.
- **Why we stopped at 1,600:** the laptop's disk, not either program. C: had 932 MB free
  after this step, and the next step (3,200 per second) would write about 50 MB more of
  feed files. The script refuses to start a step under 900 MB free (it did so once, at
  08:17, during a temporary dip to 893 MB). So the poller's breaking point is **above
  1,600 events per second and was not measured.**

## Side by side

| Step | Spark worst | Poller worst | Spark memory | Poller memory |
|---|---|---|---|---|
| Today (26) | 6.5 s | 5.0 s | 1,340 MiB | 25 MiB |
| Triple + flash sale (176) | 6.7 s | 5.7 s | 1,396 MiB | 25 MiB |
| 400 | 32.5 s (13 files late) | 7.6 s | 1,135 MiB | 26 MiB |
| 800 | 57.0 s (1,127 files late) | 7.6 s | 1,154 MiB | 26 MiB |
| 1,600 | not run | 7.4 s | | 28 MiB |

**Why the poller wins here:** each Spark batch carries fixed costs: planning the batch,
finding new files (2.4 s per batch at 400 per second, measured in Spark's own timing, on the
slow shared folder), moving rows from the Java side to Python, and writing the checkpoint.
It also keeps a 5-second rhythm. The poller has almost none of that. Both spend most of the
real work in PostgreSQL, which is outside both containers and not pinned. **What this does
not measure:** PostgreSQL's own CPU during each step (it was not sampled), so the database's
share of the laptop is missing from both columns.

## Reconciliation after the load test

`reconcile.py events_v1 poller_v1` at 08:40 UTC: **`balanced`**. 14,180 files and 1,246,213
lines on disk, every line in exactly one place under one of the two streams, and every
scoreboard cell equal to a fresh count of events. The switch between the designs (at 08:09
and again at 08:40) lost nothing and counted nothing twice: the files of each design's last
batch were read again by the other and came out as duplicates.

## Notes and things that went wrong

- The first 400-per-second run was cut short at 07:38:20, when the job stopped on a real
  bug: a re-sent copy next to an exact copy of its twin left a row with no outcome
  (`docs/data_findings.md`, finding 16b). The job stopped loudly and stored nothing
  half-way; it was fixed, tested and restarted, and the step was run again from scratch.
  Only the rerun is in the table.
- The triple step was first cut short to make a commit, and run again in full.
