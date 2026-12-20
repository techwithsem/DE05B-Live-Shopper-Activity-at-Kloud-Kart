# ADR 02: How the job writes to PostgreSQL

- **Status:** accepted, 20 Dec 2026. Used by every stream since `events_v1`; live in
  `events_v3`.
- **Decision owner:** the data engineer on the Kloud Kart live feed.

## Context

Spark has no streaming sink for PostgreSQL. Each micro-batch has to be written by our own
code, and Spark may hand the same batch over twice after a crash (reading chapter 17.1).
One batch touches five tables: `events`, `quarantine`, the live scoreboard (`scoreboard_v3`
since drill 2), `processed_files` and
`processed_batches`. Nana reads the scoreboard while it is being written, so she must
never see half a batch. Batches are small: 3,999 to 9,701 lines in the backlog run, about
80 lines per file.

## Decision

`foreachBatch` with **one PostgreSQL transaction per micro-batch** (`jobs/kloudkart/sink.py`):

1. Claim the batch in `processed_batches` (`stream_name`, `batch_id`). If the claim already
   exists, the batch was applied before: skip it.
2. `COPY` the batch's rows, as text, into a temporary `stage` table that disappears at commit.
3. Sort every staged row into exactly one outcome with set-based SQL: header, quarantined,
   written or duplicate. `INSERT ... ON CONFLICT DO NOTHING RETURNING` tells us which events
   were really new.
4. Move the scoreboard by the new events only.
5. Keep quarantined rows with their raw text and reason.
6. Record every file in `processed_files` with its line counts and `clock_timestamp()`,
   the moment just before commit when the rows become visible.
7. Commit. If any step fails, everything rolls back and Spark runs the batch again on restart.

The connection takes no password argument: psycopg reads the `PG*` variables from the
container's environment, which come from `.env`.

## Alternatives considered

| Option | Why not |
|---|---|
| Spark's JDBC writer (`batch.write.jdbc`) | Writes one table at a time, each in its own transactions. A crash between two tables leaves events without their scoreboard counts. It cannot do `ON CONFLICT`, so a replayed batch adds rows twice. |
| Row-by-row `INSERT` from Python | Correct, but one round trip per row: about 9,000 round trips for one backlog batch. `COPY` sends the batch in one stream. Not built or timed: the 9,000 is arithmetic from the batch size. |
| Delta-style `txnAppId` / `txnVersion` options | PostgreSQL ignores them. The brief rules them out. |
| Write events only, compute the scoreboard with a view | Correct counts, but every dashboard refresh would scan all events. The brief asks for a scoreboard table updated about every minute. |

## Consequences

- **Good:** all or nothing per batch, in every table. A crash at any point loses nothing
  and doubles nothing (proven by the kill test in `docs/latency_report.md` and by
  `test_sink.py`). The scoreboard always
  equals a recount of events (`reconcile.py` checks every cell).
- **Cost:** the whole batch passes through the Spark driver as text (`collect()`). That is
  fine for batches of a few thousand rows, and `maxFilesPerTrigger=50` keeps them that
  size. At hundreds of thousands of rows per batch, the driver's memory becomes the limit.
- **Cost:** the SQL in `sink.py` is ours to maintain and test. The container tests in
  `test_sink.py` and `test_scoreboard.py` cover it.
- **Cost if wrong:** if one transaction per batch turns out too slow, freshness breaks
  first, and the freshness alert would show it. The first fix to try is smaller batches
  (`MAX_FILES_PER_TRIGGER`); the load test (`docs/load_test.md`) shows where that point is.
