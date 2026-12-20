# ADR 02: Writing to PostgreSQL: all or nothing, and only once

- **Status:** accepted, 20 Dec 2026. Used by every stream since `events_v1`; live in
  `events_v3`, and unchanged under the topic stream `kafka_v1` (ADR 06). The key replaces
  a first version keyed on `event_id` alone, which the data proved wrong before it went live.
  This ADR merges the earlier "how the job writes" and "duplicate safety" records: they are
  one decision, made in one transaction.
- **Decision owner:** the data engineer on the Kloud Kart live feed.

## Context

Spark has no streaming sink for PostgreSQL, so each micro-batch is written by our own code.
One batch touches five tables: `events`, `quarantine`, the live scoreboard (`scoreboard_v3`
since drill 2), `processed_files` and `processed_batches`. Nana reads the scoreboard while it
is being written, so she must never see half a batch. Batches are small: 3,999 to 9,701 lines
in the backlog run, about 80 lines per file.

Four things can deliver the same rows twice, and each needs its own protection (reading
chapter 17.1):

| How a row arrives twice | Seen in run 1 |
|---|---|
| Spark runs a batch again after a crash (same batch number, same files) | drill 1 |
| A file is re-uploaded under a new name (new batch, new file name) | 298 files |
| The same row twice inside one file | 336 lines |
| A row copied inside its file under an **old** event id ("re-sent") | 290 lines |

And one trap: **`event_id` is not unique.** A later generator run reuses old ids for
different events (6,332 lines in run 1). Keyed on `event_id` alone, 3,196 genuine
flash-sale events were thrown away as "duplicates" in a dry run.

## Decision

`foreachBatch` with **one PostgreSQL transaction per micro-batch** (`jobs/kloudkart/sink.py`):

1. **Claim the batch** in `processed_batches` (`stream_name`, `batch_id`). If the claim
   already exists, Spark is replaying a batch that was applied before: skip it whole.
2. `COPY` the batch's rows, as text, into a temporary `stage` table that disappears at commit.
3. Sort every staged row into exactly one outcome with set-based SQL: header, quarantined,
   written or duplicate.
4. **Insert by the business key, `event_id` plus `row_hash`.** `row_hash` is a SHA-256
   fingerprint of the cleaned event without its id (time, session, customer, product,
   category, type, quantity, price, device, city, variant). `events` has that primary key,
   and rows go in with `ON CONFLICT DO NOTHING RETURNING`. A re-uploaded row has the same id
   and content, so it is a `duplicate`; a new event that reuses an old id is kept.
5. **Move the scoreboard only by the rows `RETURNING` gave back**, never by the rows that
   arrived.
6. Keep quarantined rows with their raw text and reason.
7. Record every file in `processed_files` with its line counts and `clock_timestamp()`, the
   moment just before commit when the rows become visible. A file name met again adds to its
   row: on a topic one feed batch can arrive in two micro-batches (ADR 06). A file read
   twice still shows, because the reconciliation compares these totals with the source.
8. Commit. If any step fails, everything rolls back and Spark runs the batch again.

A re-sent copy (finding 16) is caught by one more rule: inside one file, when rows share the
same content and at least one carries an id already used for other content, one row is kept
and the others are quarantined as `resent_copy`. The row already stored wins, so a re-upload
of that file adds nothing. An exact copy of a quarantined row gets the same outcome. That
last rule was added after the live feed produced the case at 07:38 on 20 Dec: the writer's
final check ("every row has an outcome") stopped the job instead of guessing, and nothing
was stored half-way.

The connection takes no password argument: psycopg reads the `PG*` variables from the
container's environment, which come from `.env`.

## Alternatives considered

| Option | Why not |
|---|---|
| Spark's JDBC writer (`batch.write.jdbc`) | One table at a time, each in its own transactions: a crash between two tables leaves events without their scoreboard counts. No `ON CONFLICT`, so a replayed batch adds rows twice. |
| Row-by-row `INSERT` from Python | Correct, but one round trip per row: about 9,000 for one backlog batch. `COPY` sends the batch in one stream. Not built or timed: the 9,000 is arithmetic from the batch size. |
| Delta-style `txnAppId` / `txnVersion` options | PostgreSQL ignores them. The brief rules them out. |
| Key on `event_id` alone | Measured: loses 3,196 real flash-sale events, because the generator reuses ids across runs. |
| Key on the content alone (no id) | Two real events can say the same thing: two views of one product by one session in the same second. The second would be lost. |
| Only the batch claim | Stops crash replays, but a re-upload is a new batch with new file names, so every row would be added again. |
| `dropDuplicates` with a watermark in Spark | Remembers keys only for the watermark's span, and forgets them when the checkpoint changes (drill 2). The database keeps the key forever. |
| Events only, scoreboard as a view | Correct counts, but every dashboard refresh would scan all events. The brief asks for a scoreboard table. |

## Consequences

- **The three-sink table** (reading chapter 17.1, with this feed's own numbers from
  `jobs/three_sinks.py`): 100 real feed files loaded three ways in a scratch schema, then
  re-uploaded under new file names. Scoreboard = views + cart adds + purchases.

  | Sink | Raw after load | Scoreboard after load | Raw after re-upload | Scoreboard after re-upload |
  |---|---|---|---|---|
  | Plain append | 7,896 | 7,896 | 15,792 | 15,792 |
  | Key on the raw table only | 7,854 | 7,896 | 7,854 | **15,792 (doubled)** |
  | Key + scoreboard from `RETURNING` (this design) | 7,830 | 7,830 | **7,830** | **7,830** |

  A key on the raw table alone keeps the raw table right and still doubles the scoreboard.
  This design is 24 rows lower than the key-only sink because it also quarantines re-sent
  copies. Output: `docs/evidence/runs_20261220/three_sinks.log`.
- **Proven:** on run 1, the 298 re-uploaded files added 0 events and moved the scoreboard by
  0 (`reconcile.py events_v1`, `balanced`). A crash at any point loses nothing and doubles
  nothing: the kill tests in `docs/latency_report.md` and ADR 06, and `test_sink.py` (a
  replayed batch is skipped; a re-upload adds nothing; an old id on a new event is kept).
- **Cost:** the whole batch passes through the Spark driver as text (`collect()`). Fine for
  a few thousand rows, and `maxFilesPerTrigger=50` keeps batches that size. At hundreds of
  thousands of rows per batch, the driver's memory becomes the limit.
- **Cost:** the key and its index grow with every event, about 94,000 rows per hour of feed
  at today's 26.2 events per second, never trimmed. The SQL in `sink.py` is ours to maintain;
  `test_sink.py` and `test_scoreboard.py` cover it.
- **Cost if wrong:** a real correction of an event (same id, new content) would be stored as
  a second event; the feed has no corrections today, and if the shop adds them this rule must
  change. If two different real events ever share both id and content, one is lost as a
  `duplicate`, visible only as a duplicate count. If one transaction per batch turns out too
  slow, freshness breaks first and the freshness alert shows it; the first fix is smaller
  batches (`MAX_FILES_PER_TRIGGER`, `docs/load_test.md`).
