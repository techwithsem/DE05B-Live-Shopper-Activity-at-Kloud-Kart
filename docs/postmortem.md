# Post-mortem: the streaming job killed in the middle of a batch

- **Date:** 20 Dec 2026 (all times UTC, from the job log, the generator log
  and PostgreSQL's `processed_batches` and `processed_files`).
- **Raw records** in `docs/evidence/runs_20261220/`:
  - `kill_test_notes.log`: the "notes" source below;
  - `latency_kill_test.log`;
  - `reconcile_after_kill.log`.

  The job log itself (18 MB of Spark output) is not committed; the lines quoted below come
  from it.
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
| 07:00:5x | `reconcile.py events_v1`: `balanced`, 1,177 files, 132,850 lines | `docs/evidence/runs_20261220/reconcile_after_kill.log` |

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
| 1 | Move the checkpoint to a Docker volume (ADR 04) | data engineer on the feed | **Done** 07:02. Restarts now take 16 to 20 s. |
| 2 | Refuse to start when the checkpoint is behind the database (lost, or an old copy) | data engineer on the feed | **Done**. Tested in `test_stream_events.py`. |
| 3 | A clean stop between batches (stop file) for planned restarts | data engineer on the feed | **Done**. Used at 07:01:52 (stopped in 2.4 s) and in the alert demo. |
| 4 | Run the freshness alert all the time, not just for demos | data engineer on the feed | **Done** 18:51 on 20 Dec. It is the `freshness_alert` service in `docker-compose.override.yml`, and Docker restarts it after a crash (tested: `docs/evidence/runs_20261220/freshness_alert_service.log`). It still needs a machine that stays on (follow-up 7). |
| 5 | Start the job as a service that restarts on its own after a crash | data engineer on the feed | Open. Same change as 4. |
| 6 | Repeat this drill on the instructor's unannounced run and update this file | data engineer on the feed | Open |

## Addendum: a real, unplanned stop the same evening

Later on 20 Dec, the laptop restarted without shutting down cleanly at 17:48 UTC. The
battery ran out (Windows' Kernel-Power events 41 and 521 at that minute). Docker and the
`events_v3` job went down with it. Raw notes:
[evidence/runs_20261220/restart_after_power_loss_notes.log](evidence/runs_20261220/restart_after_power_loss_notes.log).

**What was in flight: nothing.** The feed had ended at 16:03:51. The database's last batch
for `events_v3` was 769, committed at 16:03:50. The checkpoint was intact.

**Recovery, with the runbook only** (section 5; 2 CPUs, 4 GB):

| Time (UTC) | Step |
|---|---|
| 17:53 | Docker Desktop restarted, then `docker compose up -d`. Laptop and container clocks agreed. |
| 17:55:10.5 | job restarted with the plain command, same stream name |
| 17:55:37.9 | "started" log line: 27 s |
| 17:55:49 to 18:00:50 | 5 minutes of live feed: 100 files, 7,896 rows |
| 18:01:21 | `reconcile.py --all`: **balanced**, 16,110 files, 1,403,980 lines |

The 100 new files became queryable with a median of 3.1 s, a 95th percentile of 5.5 s and a
worst of 7.9 s; 0 took over 30 s (`jobs/latency.py`).

**Effect on Nana's numbers:**
- **Late:** no events arrived between 16:03:51 and the restart, so nothing was late.
- **Wrong:** nothing.
- **Unmonitored:** how long the job was down is not known exactly.
  - At least 7 minutes: from the power loss at 17:48 to the restart at 17:55:38.
  - At most 1 hour 41 minutes: from its last log line at 16:14:45. The log stopped being
    written when the terminal that started the job closed, so it cannot say when the job
    itself stopped.

  No alarm went off. The freshness alert was not running, and with no feed it would have
  had nothing to report anyway. That makes follow-ups 4 and 5 more urgent; 5 would also
  keep the log independent of a terminal.

**Contributing factor:** the laptop ran on battery during an unattended stretch, which the
05A lessons warn about.

| # | Action | Owner | Status |
|---|---|---|---|
| 7 | Keep the laptop on the charger whenever the job is meant to run unattended | data engineer on the feed | Open |
