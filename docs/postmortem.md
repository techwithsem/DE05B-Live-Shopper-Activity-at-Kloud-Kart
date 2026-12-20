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
| 6 | Repeat this drill on the instructor's unannounced run and update this file | data engineer on the feed | **Done** without an instructor, 20:06 on 20 Dec: a script chose the moment and kept it secret (Addendum 2). A run by the instructor is still welcome. |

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

## Addendum 2: drill 1 again, this time unannounced

The brief asks for the drills unannounced, and no instructor ran one. So a script stood in
for the instructor: `jobs/drill.py` chose a random moment in a window and kept it to itself.
At that moment it waited for the next batch to start writing, then killed the job with
`kill -9`. The operator knew a kill would come some time in the next 10 minutes, but not
when. The job ran in its own window, as the runbook says, so only the freshness alert could
announce the kill. The script's record was opened only after the reconciliation.

- **Machine:** the Spark container, 2 CPUs and 4 GB. The laptop's battery was at 13%.
- **Raw records** in `docs/evidence/runs_20261220/`, all starting `drill1_unannounced_`:
  - `notes.log`: the operator's notes;
  - `record.log`: the script's record;
  - `emails.log`, `alert_service.log`, `job_log_excerpt.log`.

  Also there: `gen_drill1_unannounced.log`, `latency_drill1_unannounced.log` and
  `reconcile_after_drill1_unannounced.log`.

### Timeline (UTC, 20 Dec 2026)

| Time | Event | Source |
|---|---|---|
| 20:03:13 | Job running, started in its own window | job log |
| 20:04:02.6 | Feed starts: 12 minutes, a file every 3 s (236 files, 18,439 rows) | generator log |
| 20:04:10.7 | Drill armed: a moment between 120 and 420 s from now, kept secret | drill record |
| 20:06:47.8 | The chosen moment (157.0 s); the script waits for a batch to start writing | drill record |
| 20:06:50 | Spark plans batch 861 (`offsets/861`) | job log |
| **20:06:52.4** | **Job killed** (`kill -9` on Java and Python) while batch 861 was being written. Batch 860 was the last finished. | drill record |
| 20:07:16 | Alert check: the oldest waiting file is 30.2 s old (first check over 30 s) | alert log |
| **20:07:27.1** | **`[FIRING]` email**, 40 s behind (second check over) | inbox |
| 20:07:29.6 | The operator sees the email | inbox watch |
| 20:07:52.3 | Runbook 4.1, then 5.1: `pgrep` shows nothing, so the job is dead | notes |
| 20:07:5x | 5.3: the log's last plan is batch 861, with no `batch 861:` line after it. `processed_batches` has no claim for 861, so its transaction rolled back. | notes |
| 20:08:04.7 | 5.4: restarted with the runbook's command and the same stream name | notes |
| 20:09:08.0 | Job started (63 s) | job log |
| about 20:09:40 | **The alert crashes** (`FileNotFoundError`). Docker restarts it at 20:10:01. | alert log |
| 20:09:43.9 | Batch 861 replayed and written once: 147 lines (139 written, 4 duplicates, 2 headers, 2 quarantined) | job log |
| 20:10:17.1 | A second `[FIRING]` email, 54 s behind: the restarted alert had forgotten it was firing | inbox, alert log |
| 20:10:23.0 | Backlog cleared: the last file over 30 s becomes queryable | `processed_files` |
| 20:10:37.5 | `[RESOLVED]` email, 8 s behind | inbox |
| 20:16:04 | Feed ends | generator log |
| 20:18:38 | 5.6: `reconcile.py --all`: **balanced** (16,346 files, 1,422,648 lines) | reconcile log |
| 20:23:46 | Alert service restarted with the fix for its crash | notes |

**Time to detect:** 34.7 s, from the kill to the `[FIRING]` email. The oldest waiting file
had landed about 6 s before the kill, so the 30-second threshold was crossed sooner than the
40 to 50 s the alert design expects.

**Time to recover:** 3 min 31 s, from the kill to the backlog cleared:
- 72 s to decide and restart;
- 63 s of start-up;
- 75 s to replay batch 861 and catch up.

### Effect on Nana's numbers

- **Late:** the 236 files of the feed became queryable with a median of 8.0 s, a 95th
  percentile of 168.3 s and a worst of 197.8 s. 62 files took over 30 s (`latency.py`). The
  scoreboard was up to about 3 minutes behind for about 3.5 minutes.
- **Never wrong:** the kill rolled batch 861 back, and the replay wrote it once. The
  reconciliation found every line in exactly one place.

### What the drill found

1. **The alert crashed while the job caught up.** It listed the landing folder, then read
   each file's landing time. Spark moved a file to the archive between the two steps, and
   the read failed. Docker restarted the alert by itself, so checks resumed after about
   30 s without anyone acting. **Fixed the same evening:** a file that has gone is done, not
   waiting. This is `landing_time` in `freshness_alert.py`, with a test.
2. **A restarted alert forgets it was firing.** Its second `[FIRING]` email was true (54 s
   behind), but it reads like a second incident. The documented behaviour (runbook section
   4) allowed this; follow-up 9.
3. **The restart took 63 s.** That is against 16 to 20 s just after the checkpoint moved to
   the Docker volume (follow-up 1); the restart at 20:02 took 41 s. The cause is not known.
   The low battery may have slowed the laptop, but that is a guess, not a measurement.
4. **The runbook worked as written.** Step 3's log hint found batch 861 straight away.

### Contributing factors

- The alert's listing and its check of each file were two separate steps, and the job moves
  files in between.
- The alert keeps its state only in memory.
- The job is still started by hand, and nothing restarts it (follow-up 5).

| # | Action | Owner | Status |
|---|---|---|---|
| 8 | Do not crash when a file is archived during a check | data engineer on the feed | **Done** 20:23, tested in `test_freshness_alert.py` |
| 9 | Keep the alert's firing state across a restart, so a restart sends no second `[FIRING]` | data engineer on the feed | Open |
| 10 | Find out why a restart now takes 40 to 63 s | data engineer on the feed | Open |

## Addendum 3: test data written into the live tables (20:28 to 20:33)

While the new tests ran in the container, one test wrote a two-event test file into the
live tables. A test fixture ran before the fixture that gives each test its own empty
schema. So its writes went to the live schema, under the test stream name `poller_test`.

- **Effect on Nana's numbers:** from 20:28:49 to 20:33:28, the scoreboard cell for 10:00
  UTC, Fashion, iOS showed 2 views that never happened. No real event falls in that minute,
  so no real number changed.
- **Found by:** the test itself failed, because its own schema was empty. A read-only check
  of the live tables for test stream names then found the rows.
- **Repair:** 5 rows (2 events, 1 file record, 1 batch claim, 1 scoreboard cell). They were
  saved in [evidence/runs_20261220/test_rows_removed_from_live_tables.log](evidence/runs_20261220/test_rows_removed_from_live_tables.log),
  then removed in one transaction. That transaction would have stopped if any real event
  had shared the cell.
- **What the system allowed:** a test could reach the database before its own schema
  existed, and nothing stopped that connection from using the live schema.
- **Proof:** `reconcile.py --all`, run after the removal, says **balanced**: 16,346 files
  and 1,422,648 lines, the same totals as after the drill
  ([evidence/runs_20261220/reconcile_after_test_rows_removed.log](evidence/runs_20261220/reconcile_after_test_rows_removed.log)).

| # | Action | Owner | Status |
|---|---|---|---|
| 11 | Make it impossible for a test to write into the live tables | data engineer on the feed | **Done** 20:33. Every test now starts pointed at a schema that does not exist (`no_live_tables` in `conftest.py`), so a connection made too early fails loudly. The early fixture is now a step inside the test. |
