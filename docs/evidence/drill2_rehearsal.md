# Drill 2 rehearsal: switching to a new stream and a new scoreboard

Date: 20 December 2026 (all times UTC). Spark job on the pinned container (2 CPUs, 4 GB),
`local[2]`, checkpoint on the Docker volume. The database runs in its own container on the
same laptop (Intel i5-8265U, 15.8 GB). Raw notes:
[runs_20261220/drill2_rehearsal_notes.log](runs_20261220/drill2_rehearsal_notes.log).
Feed during the drill: [runs_20261220/gen_drill2.log](runs_20261220/gen_drill2.log).

## What was rehearsed, and what was not

The steps in [runbook section 6](../runbook.md) were followed, in order: stop, keep the old
checkpoint, fill a new scoreboard table, start a new stream, then reconcile.

**The scoreboard rule itself was not changed.** `scoreboard_v2` has the same shape as
`scoreboard` (`CREATE TABLE scoreboard_v2 (LIKE scoreboard INCLUDING ALL)`), and the
counting rule in `jobs/kloudkart/scoreboard.py` stayed as it was. So this rehearsal proves
the switch-over (no file lost, nothing counted twice, the old table frozen), not a new
rule. A real drill 2 adds `jobs/sql/004_scoreboard_v2.sql` and a code change on top.

## Timeline

| Time (UTC) | Step | Result |
|---|---|---|
| 09:26:55.0 | 1. stop file written for `events_v1` | log line "stop file found" at 09:26:56.2; last batch 550 |
| 09:27:00.1 | 2. checkpoint moved aside | now `events_v1_retired_20261220` on the volume; nothing deleted |
| 09:28:27.2 | 3. `scoreboard_v2` created | same shape as `scoreboard` |
| 09:28:27.9 | 4. `rebuild_scoreboard.py` into `scoreboard_v2` | 3,138 rows; totals equal to the v1 scoreboard |
| 09:28:37.4 | 5. `events_v2` started | batch 0 picked up the one file v1 had not archived yet |
| 09:29:29 to 09:32:31 | normal feed for 3 minutes | 60 files, 4,718 rows written by the generator |
| 09:33:12.7 | 6. reconcile `events_v1 events_v2` | **not balanced**: see below |
| 09:34:51.6 | 6. reconcile `events_v1 poller_v1 events_v2` | **balanced** |

The job was down from 09:26:56 (v1 stopped) until v2 started at 09:28:37: about 1 minute
41 seconds, measured from the times above. Most of that was time between the steps, not work done by them.
The rebuild itself took under 10 seconds.

## The numbers

| Check | Value | Source |
|---|---|---|
| v1 scoreboard totals at the stop (views, cart adds, purchases) | 971,676 / 152,201 / 34,086 | query in the notes |
| `scoreboard_v2` after the rebuild | 971,676 / 152,201 / 34,086 | `rebuild_scoreboard.py` output |
| v1 files committed after the stop | 0 | query in the notes |
| v1 scoreboard after the drill | 971,676 / 152,201 / 34,086, last change 08:38:59 | query in the notes |
| `events_v2` batches and files | batches 0 to 37, 61 files, 4,777 lines | `processed_files` |
| `scoreboard_v2` after the drill | 975,600 / 152,778 / 34,211 | query in the notes |
| Reconcile, all three streams | 14,240 files on disk, 1,250,990 lines, `balanced` | reconcile output |

The file v1 left behind (`canary_20261220T084017803076.csv`) holds a header only. Both v1
and v2 recorded it; it wrote nothing and moved nothing.

## What went wrong in the rehearsal

The first reconciliation named only `events_v1` and `events_v2`. It reported 6,729 files
"not processed yet". Those files were not lost. The baseline poller (`poller_v1`) had
processed them during the load tests, and the reconciliation was not told about it. With
all three names it printed `balanced`.

The runbook allowed this mistake: step 6 gave a command with two names and did not say how
to find every stream. **Fixed:** step 6 now says to list the streams in `processed_files`
first and name them all.

## State after the drill

**Superseded** later the same day by the live drill 2 (`events_v2` to `events_v3`):
see [drill2_live.md](drill2_live.md). As it was at 09:35 UTC:

- `events_v2` is the live stream, writing to `scoreboard_v2`.
- `scoreboard` (v1) and the retired checkpoint `events_v1_retired_20261220` are kept, not
  deleted, as the record of the day before the switch.
- A plain start (default name `events_v1`) is refused by the stale-checkpoint check,
  because the database holds batches up to 550 for `events_v1` and its checkpoint folder
  is gone. Runbook section 6, step 8, gives the `events_v2` start command.
