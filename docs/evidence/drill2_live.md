# Drill 2 on a live feed: a scoreboard change the checkpoint cannot absorb

**Date and machine.** 20 December 2026, all times UTC. Spark job on the pinned container
(2 CPUs, 4 GB), `local[2]`, checkpoint on the Docker volume. The database ran in its own
container on the same laptop (Intel i5-8265U, 15.8 GB).

**Raw records.**
- Notes, with every query result as it was printed:
  [runs_20261220/drill2_live_notes.log](runs_20261220/drill2_live_notes.log).
- Feed: [runs_20261220/gen_drill2_live.log](runs_20261220/gen_drill2_live.log).

**Why** this approach was chosen over the alternatives:
[ADR 05 (part 2)](../decisions/ADR-05-landing-folder-checkpoint-and-trigger.md).

## The change

No change had been handed out for the drill by the time of submission, so a realistic one
was chosen. It changes both the key and the measures, so the old table cannot hold it.

| | Before (`scoreboard_v2`, stream `events_v2`) | After (`scoreboard_v3`, stream `events_v3`) |
|---|---|---|
| One row per | minute, category | minute, category, **device** |
| Counts | views, cart adds, purchases | views, cart adds, purchases, **units purchased** |

**Code.** The rule changed in `jobs/kloudkart/scoreboard.py`, with the new table in
`jobs/sql/003_scoreboard_v3.sql`. The view and Nana's queries now read the new table.

**Defaults.** The default stream name (`events_v3`) and table (`scoreboard_v3`) changed in
code, so a plain start uses them.

**Checked before the switch:**
- every checker passed;
- the container tests passed, including one new test for the device rows and units:
  100 then, 101 after `reconcile.py --all` was added.

**The old job kept running during the change.** All of this was prepared while `events_v2`
kept processing the live feed. It loads its code only at start.

## Timeline

| Time (UTC) | Step | Result |
|---|---|---|
| 14:33:47 | live feed started (normal rate, 90 minutes) | `events_v2` processing it |
| 14:53:54.4 | stop file written for `events_v2` | "stop file found" at 14:54:04.8; last batch 127, committed 14:54:04.1 |
| 14:54:22.8 | old checkpoint moved aside | `events_v2_retired_20261220`; nothing deleted |
| 14:54:37.5 to 14:55:30.9 | `rebuild_scoreboard.py` (creates and fills `scoreboard_v3`) | 7,259 rows in 53 s |
| 14:55:37.3 | `events_v3` started with the plain command | "started" log line at 14:57:28.6 |
| 14:58:54.1 | first `events_v3` batch committed | batch 0: 4,014 lines from 50 waiting files |
| about 15:00:03 | `events_v3` caught up | batches back to one or two files |
| 15:01:31 | mid-feed checks | old tables still frozen; 0 events written twice |
| 16:03:51 | feed ended | 1,770 files, 143,261 rows |
| 16:04:38 | `reconcile.py --all` | **balanced** |

**Gap in the scoreboard:** 4 min 50 s, from 14:54:04 to 14:58:54. ADR 05 (part 2) breaks it down.
Files kept landing during the gap, and none was lost.

## Proof

**1. History was rebuilt exactly.** The new table's totals equal the old one's at the stop,
for every measure the two rules share.

| | Views | Cart adds | Purchases | Units purchased |
|---|---|---|---|---|
| `scoreboard_v2` at the stop | 1,000,784 | 156,676 | 35,044 | (not in the old rule) |
| `scoreboard_v3` after the rebuild | 1,000,784 | 156,676 | 35,044 | 48,688 |

The rebuild also checked every cell against a fresh count before it committed.

**2. Nothing was skipped or counted twice across the switch.** After the feed ended:

```
stream events_v1, events_v2, events_v3, poller_v1: 16010 files on disk
lines read            1395988
  header lines        15756
  events written      1302859
  duplicates skipped  58055
  quarantined         19318
balanced
```

- **Every file was accounted for:** each of the 16,010 files on disk is recorded by a
  stream, and its line count matches.
- **The events and quarantine tables agree with what the streams recorded.**
- **Every `scoreboard_v3` cell equals a fresh count of `events`** under the new rule.

**3. No file was read twice in this switch, and none was ever stored twice.**
- No file was recorded by both `events_v2` and `events_v3`. The last v2 file
  (`events_000448_20261220T145358.csv`, batch 127) had already been archived when v2
  stopped. v3's first file was the next one, `events_000449`, which landed at 14:54:01.7,
  during the stop.
- 87 files are recorded by two streams, all from earlier work:
  - 86 by `events_v1` and the baseline poller, during the load tests;
  - 1 header-only canary file, by `events_v1` and `events_v2`, in the rehearsal switch.
- For all 87, events were written by one stream only: 0 files had events written twice.

**4. The old tables stopped at the switch, and stayed there.**

| Table | Views / cart adds / purchases after the drill | Last change |
|---|---|---|
| `scoreboard` (v1) | 971,676 / 152,201 / 34,086 | 08:38:59 (the rehearsal switch) |
| `scoreboard_v2` | 1,000,784 / 156,676 / 35,044 | 14:54:03.9 (the last v2 batch) |

0 `events_v2` files were committed after its stop.

**5. The new stream met the promise.** From 15:01:00 to 16:03:52, after catching up:

| Files | Median | 95th percentile | Worst | Over 30 s |
|---|---|---|---|---|
| 1,251 | 3.1 s | 5.4 s | 11.0 s | 0 |

Source: `jobs/latency.py`; 2 CPUs, 4 GB.

## State after the drill

- `events_v3` is the live stream, writing to `scoreboard_v3`.
- These are kept, not deleted, until the day's numbers are signed off:
  - retired checkpoints `events_v1_retired_20261220` and `events_v2_retired_20261220`;
  - tables `scoreboard` and `scoreboard_v2`.

## What went less well

- **The gap was longer than it needed to be.** The new job took 1 min 51 s to start,
  against 16 to 20 s for earlier restarts on the same volume. This was not investigated.
  Follow-up (owner: data engineer on the live feed): time a start on its own before the
  next rule change.
- **The freshness alert was not running during the drill.** A gap of almost 5 minutes
  would have fired it. Follow-up (owner: data engineer on the live feed): announce a
  planned switch to the on-call person, and run the alert during the next one.
