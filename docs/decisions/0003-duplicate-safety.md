# ADR 0003: How raw events and scoreboard counts stay duplicate-safe

- **Status:** accepted, 20 Dec 2026. Replaces a first version keyed on `event_id` alone,
  which the data proved wrong before it went live.
- **Decision owner:** the data engineer on the Kloud Kart live feed.

## Context

Four different things can deliver the same rows twice, and each needs its own protection
(reading chapter 17.1):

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

Three protections, all inside the batch's one transaction (ADR 0002):

1. **Batch claim.** `processed_batches` has the key (`stream_name`, `batch_id`). A batch
   whose claim already exists is skipped as a whole. This handles Spark's own replays.
2. **Business key: `event_id` plus `row_hash`.** `row_hash` is a SHA-256 fingerprint of
   the cleaned event without its id (time, session, customer, product, category, type,
   quantity, price, device, city, variant). `events` has the primary key
   (`event_id`, `row_hash`), and new rows go in with `ON CONFLICT DO NOTHING`. A
   re-uploaded row has the same id and the same content, so it is a `duplicate`. A new
   event that reuses an old id has different content, so it is kept.
3. **The scoreboard moves only by rows that were really new.** It adds the rows that
   `INSERT ... RETURNING` gave back, never the rows that arrived.

A re-sent copy (finding 16) is caught by one more rule: inside one file, when rows share
the same content and at least one of them carries an id already used for other content,
one row is kept and the others are quarantined as `resent_copy`. The row already stored
wins, so a re-upload of that file keeps the same row and adds nothing. An exact copy of a
quarantined row gets the same outcome. That last rule was added after the live feed
produced the case at 07:38 on 20 Dec: the writer's final check ("every row has an
outcome") stopped the job instead of guessing, and nothing was stored half-way.

## Alternatives considered

| Option | Why not |
|---|---|
| Key on `event_id` alone | Measured: loses 3,196 real flash-sale events, because the generator reuses ids across runs. |
| Key on the content alone (no id) | Two real events can say the same thing: two views of one product by one session in the same second. Keyed on content alone, the second would be lost. |
| Only the batch claim | Stops crash replays, but a re-upload is a new batch with new file names, so every row would be added again. |
| Only the business key | Stops re-uploads, but the scoreboard is a sum. A replayed batch would find no new events, which is safe, but only because of rule 3. The claim makes the intent explicit and skips the work. |
| `dropDuplicates` with a watermark in Spark | Remembers keys only for the watermark's span, and loses that memory when the checkpoint changes (drill 2). The database keeps the key forever. |

## Consequences

- **The three-sink table** (reading chapter 17.1, reproduced with this feed's own numbers by
  `jobs/three_sinks.py`): 100 real feed files from the archive loaded three ways in a scratch
  schema, then re-uploaded under new file names. Scoreboard = views + cart adds + purchases.

  | Sink | Raw after load | Scoreboard after load | Raw after re-upload | Scoreboard after re-upload |
  |---|---|---|---|---|
  | Plain append | 7,896 | 7,896 | 15,792 | 15,792 |
  | Key on the raw table only | 7,854 | 7,896 | 7,854 | **15,792 (doubled)** |
  | Key + scoreboard from `RETURNING` (this design) | 7,830 | 7,830 | **7,830** | **7,830** |

  A key on the raw table alone keeps the raw table right and still doubles the scoreboard,
  exactly as chapter 17.1 found. This design keeps both. It is 24 rows lower than the
  key-only sink because it also quarantines re-sent copies, which a key on `event_id` plus
  content cannot catch. Output: `docs/evidence/runs_20261220/three_sinks.log`.
- **Proven on run 1** (`reconcile.py events_v1`, `balanced`): the 298 re-uploaded files
  (batches 12 to 17) added 0 events and moved the scoreboard by 0.
- **Proven by tests** (`test_sink.py`): a replayed batch is skipped; a re-upload adds
  nothing; an old id on a new event is kept; a re-sent copy is quarantined, and a
  re-upload of it adds nothing; same content under fresh ids is kept.
- **Cost:** the key and its index grow with every event: about 94,000 rows per hour of feed
  at today's 26.2 events per second, never trimmed.
- **Cost:** a real correction of an event (same id, new content) would be stored as a second
  event. The feed has no correction messages today. If the shop adds them, this rule must
  change.
- **Cost if wrong:** if two different real events ever share both id and content, one is lost
  as a `duplicate`, and it shows in `processed_files` and the reconciliation only as a
  duplicate count, not as an error. In run 1, 336 lines repeated both the id and the
  content of a line in their own file; we read them as copies.
