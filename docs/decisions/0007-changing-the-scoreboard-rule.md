# ADR 0007: How a change to the scoreboard rule is shipped

- **Status:** accepted, 20 Dec 2026. Used in drill 2 on a live feed
  ([evidence/drill2_live.md](../evidence/drill2_live.md)).
- **Decision owner:** the data engineer on the Kloud Kart live feed.

## Context

The scoreboard is the table Nana's team watches. Its rule (what one row means, and what it
counts) lives in one place, `jobs/kloudkart/scoreboard.py`. Drill 2 changed that rule while
the feed was running:

- **before:** one row per minute and category, with views, cart adds and purchases;
- **after:** one row per minute, category **and device**, with **units purchased** added.

The old table cannot hold the new rows: its key has no device column. Whatever we do, the
new table needs the day's history, or Nana's numbers would restart from zero at the switch.

One fact shapes the options. In this design the scoreboard is **not** kept in Spark's
checkpoint. The job counts in PostgreSQL, inside the batch transaction (ADR 0002). The
checkpoint only records which files each batch read. So a rule change does not corrupt the
checkpoint, as it would with a Spark windowed aggregation (ADR 0004). The checkpoint still
"cannot absorb" the change in another sense: everything it has counted went into the old
table, with the old rule.

## Decision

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

## Alternatives considered

| Option | Why not |
|---|---|
| **Keep the same stream and checkpoint, swap the table and restart** | It would work here, because the checkpoint holds no counts. Rejected for two reasons. (1) Rollback: the old checkpoint keeps moving forward, so going back to the old rule means rebuilding the old table too. With a retired checkpoint, the old job can restart exactly where it stopped. (2) Audit: `processed_files` says which stream, and so which rule, counted each file. One stream name across two rules hides the switch. |
| **Change the old table in place** (`ALTER TABLE` to add device, then recount) | Nana's dashboard would read a half-changed table during the recount, and the old numbers would be gone. The old table is the record of what she saw before the switch. |
| **Delete the checkpoint and restart under the same name** | Spark would number its batches from 0 again. The database has already claimed those numbers for that stream, so every new batch would be skipped as "applied before", and its files archived unread. The job refuses to start in this case (runbook, section 7). |
| **No scoreboard table: a view over `events`** | It is always right and never needs a rebuild, but every refresh scans the day's events: about a million rows on 20 Dec. The brief asks for a table that is updated every minute. |
| **Run old and new streams side by side** | Two jobs on 2 CPUs would slow both (the load test shows where one job falls behind, ADR 0001), and both would read the same files. |

## Consequences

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
  day (ADR 0005). Why this start took 1 min 51 s was not investigated. **Follow-up:**
  time the start on its own. It is the largest part of the gap.
- **Cost:** the freshness alert would fire during a switch that long. It was not running
  during the drill. A real switch should be announced to the on-call person first.
- **Cost:** checking one stream alone is no longer enough, because several streams share
  the folder. `reconcile.py --all` was added for that reason.
- **Cost if wrong:** if the rebuild were wrong, Nana would see wrong history for the whole
  day. The rebuild checks every cell against a fresh count before it commits and rolls
  back otherwise. The worst case is a longer gap, not a wrong number.
