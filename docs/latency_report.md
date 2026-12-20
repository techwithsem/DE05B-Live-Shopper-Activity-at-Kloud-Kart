# Latency report: does "queryable within 30 seconds" hold?

Raw outputs of every run quoted here: `docs/evidence/runs_20261220/`.

**Short answer: yes, on today's feed.** On the chosen setup the median was 3.3 s, the 95th
percentile 5.5 s and the worst 8.1 s, over 200 live files, with **0 files over 30 s**. It does
**not** hold while the job is down: a crash or a stop costs about 20 seconds of restart plus
the time until someone restarts it, and the freshness alert covers that case.

## Machine (every number below)

| Part | Size |
|---|---|
| Laptop | Intel Core i5-8265U (4 cores, 8 threads), 15.8 GB RAM, Windows 11, on the charger |
| Docker Desktop VM | 6 CPUs, 9.7 GB |
| **Spark container** | **pinned to 2 CPUs and 4 GB**, Spark 4.1.3, `--master local[2]` |
| PostgreSQL 16 container | not pinned (shares the VM) |
| Generator | on the laptop (not in Docker), writing to `./landing` |

## How it is measured

- **Landed:** the file's own modification time (`_metadata.file_modification_time`).
- **Queryable:** `clock_timestamp()` read inside the batch's transaction just before it
  commits, stored per file in `processed_files.committed_at`. The rows become visible at
  that commit.
- **Per file:** queryable minus landed. `jobs/latency.py <stream> <since> <until>` gives the
  median, 95th percentile (p95), worst, and the files over 30 s, for one time window.
- **Clock check:** the laptop and the container read the time one after the other at
  06:38:11.642 and 06:38:12.447 (UTC). The gap is the time between the two commands, so the
  clocks agree to under a second.
- **Second, independent check:** `jobs/canary.py` drops a header-only file (no events, so
  Nana's numbers are untouched) and polls PostgreSQL until the file shows up.

## Results

| Run (20 Dec 2026, UTC) | Files | Median | p95 | Worst | Over 30 s | Source |
|---|---|---|---|---|---|---|
| Normal feed, 10 min, checkpoint on the OneDrive shared folder (06:38:42 to 06:48:45) | 200 | 4.3 s | 10.6 s | 13.0 s | 0 | `latency.py` |
| **Normal feed, 10 min, checkpoint on a Docker volume (07:03:08 to 07:13:12): the chosen setup** | **200** | **3.3 s** | **5.5 s** | **8.1 s** | **0** | `latency.py` |
| Canary, quiet feed | 1 | 3.5 s, 2.5 s | | | 0 | `canary.py` |
| Kill test window: job killed mid-batch at 06:57:15, restarted at 06:57:33 (06:55:40 to 06:59:45) | 80 | 93.3 s | 173.9 s | 183.8 s | 80 | `latency.py` |
| Alert demo: job stopped on purpose at 07:15:48 for 56 s | see ADR 0006 | | | | | Mailpit |

The backlog run at the start (895 files that had waited about an hour before the job first
started) is not a latency measurement, so it is left out.

### Per minute, chosen setup

Steady from the first minute to the last. The median for each minute was between 2.7 s and
3.6 s, and the worst between 4.3 s and 8.1 s.

### Why the shared folder was slower

On the shared folder, latency was steady at about 3.4 s until 06:46, then rose to 7 to 10 s.
Spark's own timing showed why: finding new files took 0.28 s per batch for batches 0 to 99,
and 3.9 s per batch from batch 100 on. From batch 100, Spark clears checkpoint files older
than 100 batches, which means listing about 200 files per folder. On the OneDrive shared
folder that takes 1.1 to 1.4 s per folder, on a Docker volume 0.0016 s. The decision and the
move are in ADR 0005.

## What happens during a crash (kill test)

1. 06:57:13: Spark planned batch 138 (13 files) and wrote it to its checkpoint.
2. 06:57:15.5: the job was killed with `kill -9`, before the batch's transaction committed.
   PostgreSQL had no claim for batch 138, so nothing of it was stored.
3. 06:57:33: restarted with the runbook's command, same stream name.
4. 06:59:11: the stream resumed at batch 138. This start-up took 98 s because the checkpoint
   was still on the shared folder; it now takes 16 to 20 s.
5. 06:59:26: batch 138 committed with exactly the planned files: 1,036 written, 10 duplicates,
   13 headers, 13 quarantined.
6. After the feed stopped, `reconcile.py events_v1` printed `balanced` for 1,177 files and
   132,850 lines: nothing lost, nothing counted twice, every scoreboard cell equal to a
   recount.

Files that landed during the outage waited for the restart, which is why that window's
numbers are high. Freshness during an outage depends on how fast a person restarts the job.
That is what the freshness alert is for (ADR 0006).

## Verdict

- **Today's feed:** 30 seconds holds with a wide margin (worst 8.1 s).
- **Higher rates:** see `docs/load_test.md`.
- **Outages:** 30 seconds does not hold while the job is down. The alert fires 40 to 50 s
  after the first file starts waiting, and a restart then costs about 20 s.

## Could not verify

- Latency with the laptop on battery or after sleep. All runs were on the charger, awake.
- Latency over hours. The longest live run was 10 minutes. Spark's checkpoint stays at about
  200 files per folder, because it keeps only the last 100 batches, so we expect no drift,
  but that was not measured beyond 121 batches.
