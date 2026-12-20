# Post-mortem: the streaming job killed in the middle of a batch

- **Date:** 20 Dec 2026 (all times UTC, from `logs/stream_events_v1.log`, the generator log
  and PostgreSQL's `processed_batches` and `processed_files`).
- **What this was:** a rehearsal of drill 1, run on purpose on a live feed, recovered with
  only `docs/runbook.md`. The instructor's unannounced drills follow the same steps; this
  file is updated after them.
- **Blameless:** this is about what the system allowed, not about who did what.

## Summary

The job was killed with `kill -9` two seconds after Spark had planned batch 138 and before
the batch's database transaction committed. It was restarted with the runbook's command. The
batch ran again with the same 13 files and was stored exactly once. The reconciliation
afterwards was `balanced`. Nana's numbers were **late** by up to about 3 minutes for 80 files.
They were **never wrong**: nothing was lost and nothing was counted twice.

## Timeline

| Time | Event | Source |
|---|---|---|
| 06:55:17 | Job running (new code just deployed), checkpoint on the OneDrive shared folder | job log |
| 06:55:40 | Live feed starts: 4 minutes, a file every 3 s | generator log |
| 06:57:00 | Batch 137 committed (14 files). It waited for the slow start-up after the 06:55 deploy. | job log, `processed_batches` |
| 06:57:13 | Spark plans batch 138 (13 files) and writes it to the checkpoint (`offsets/138`) | job log |
| **06:57:15.5** | **Job killed** (`kill -9` on the driver and Spark) | notes |
| 06:57:15.5 | Detected: the person who killed it knew. No alert was running at the time. | notes |
| 06:57:2x | Runbook section 5: process gone; `commits` ends at 137; no claim for batch 138 in `processed_batches`, so the batch had not committed | `pgrep`, checkpoint, SQL |
| 06:57:33 | Restarted with the runbook's start command, same stream name | notes |
| 06:59:11 | Stream resumed at batch 138: 98 s of start-up, mostly Spark listing its checkpoint folders on the shared folder | job log |
| 06:59:26 | Batch 138 committed with its planned 13 files: 1,036 written, 10 duplicates, 13 headers, 13 quarantined | job log |
| 06:59:43 | Feed ends | generator log |
| 07:00:11 | Backlog cleared (batch 140) | `processed_files` |
| 07:00:51 | Canary queryable after 10.6 s | `canary.py` |
| 07:00:5x | `reconcile.py events_v1`: `balanced`, 1,177 files, 132,850 lines | `logs/reconcile_after_kill.log` |

**Time to recover:** 3 min 56 s from the kill (06:57:15) to the backlog cleared (07:00:11).
**Time to detect:** immediate here, but only because it was a rehearsal. With the freshness
alert running, detection would have taken 40 to 50 s (measured in the alert demo at 07:16).

## Effect on Nana's numbers

- **Late:** the 80 files that landed between 06:55:40 and 06:59:43 became queryable after a
  median of 93 s, a 95th percentile of 174 s and a worst of 184 s, against the 30-second
  promise. The scoreboard was up to about 3 minutes behind for about 4 minutes.
- **Never wrong:** the batch in flight was replayed once and counted once. The
  reconciliation found every line in exactly one place, and every scoreboard cell equal to a
  fresh count of events.

## What was in flight, and what happened to it

Batch 138: 13 files, 1,072 lines. Spark had written its plan (`offsets/138`) but not its
commit (`commits/137` was the last). The database had no claim for batch 138, so the
transaction had not committed and PostgreSQL discarded whatever part of it had started. On
restart, Spark ran batch 138 again from its plan, with exactly the same files. Had the kill
come after the commit, the claim would have been there, and the replay would have been
skipped with `batch 138 was applied before`. Both paths are covered by `test_sink.py`.

## Contributing factors

1. **The checkpoint was on the OneDrive shared folder.** Start-up spent about a minute listing
   checkpoint folders. That one factor turned a 20-second restart into 98 seconds, and the
   deploy restart just before into about 100 seconds.
2. **No freshness alert was running.** In a real crash, nobody would have known until someone
   looked at the scoreboard.
3. **The job is started by hand** with a long command in a terminal window. Nothing restarts
   it on its own.
4. **The last batch before a stop leaves its files in `landing/`** until the next batch. It
   looks like a backlog but is not one, and it could mislead someone on call. (The runbook
   now explains it, and the alert ignores those files.)

## What went well

- One transaction per batch plus the batch claim: the in-flight batch was neither lost nor
  doubled, with no manual repair.
- The runbook was enough: confirm dead, check the claim, restart, reconcile.
- `reconcile.py` gives a yes-or-no answer in seconds.
- The checkpoint was not touched. Deleting it would have made things worse: the job now
  refuses to start if its checkpoint is behind the database.

## Follow-up actions

| # | Action | Owner | Status |
|---|---|---|---|
| 1 | Move the checkpoint to a Docker volume (ADR 0005) | data engineer on the feed | **Done** 07:02. Restarts now take 16 to 20 s. |
| 2 | Refuse to start when the checkpoint is behind the database (lost, or an old copy) | data engineer on the feed | **Done**. Tested in `test_stream_events.py`. |
| 3 | A clean stop between batches (stop file) for planned restarts | data engineer on the feed | **Done**. Used at 07:01:52 (stopped in 2.4 s) and in the alert demo. |
| 4 | Run the freshness alert all the time, not just for demos | data engineer on the feed | Open. Needs a long-running service in the compose file. |
| 5 | Start the job as a service that restarts on its own after a crash | data engineer on the feed | Open. Same change as 4. |
| 6 | Repeat this drill on the instructor's unannounced run and update this file | data engineer on the feed | Open |
