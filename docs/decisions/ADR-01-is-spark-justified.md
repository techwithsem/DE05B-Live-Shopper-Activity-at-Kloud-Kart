# ADR 01: Is Spark justified at this volume?

## My guess before measuring (written first, kept as it was)

Today's feed looks small: one file of 40 to 120 rows every 3 seconds. A plain Python
program that checks the folder every few seconds and writes with PostgreSQL's `COPY` should
keep up with it, and with three times it, on one ordinary machine. If Spark earns its place
here, I expect it to be for safe restarts and a later switch to a queue, not for speed.

## Context

- **Today's volume (measured):** the normal feed delivers **26.2 events per second**
  (31,485 rows in 20 minutes) and a flash sale **58.7** (35,206 rows in 10 minutes), from the
  generator's own counts (`docs/evidence/feed_run_1_generator.log`). Triple is 79; triple
  in a flash sale, 176.
- **Target:** a file's rows can be queried within 30 seconds of the file landing.
- **Machine:** each design in its own container pinned to **2 CPUs and 4 GB**, on a laptop
  with an Intel Core i5-8265U (4 cores, 8 threads) and 15.8 GB RAM. PostgreSQL 16 in its own
  container, not pinned, shared by both designs.
- **Constraint:** no cloud budget. Everything runs on one ordinary machine.

## Options

1. **Spark Structured Streaming** (`stream_events.py`): a batch every 5 seconds, at most 50
   files per batch, one PostgreSQL transaction per batch, a checkpoint for restarts.
2. **A plain Python poller** (`baseline_poller.py`), built and run: list the folder, read new
   files with the `csv` module, clean them with the same rules, write them with **the same**
   batch writer and SQL. It remembers the files it has done in PostgreSQL, in the same
   transaction, so a restart simply carries on.
3. **A poll every minute**, as the developer suggested. Rejected without running it: a file
   that lands just after a poll waits up to 60 seconds, which already breaks 30 seconds.

## The numbers

Same machine, same limits, same feed, 3 minutes per step. Worst file, and memory, from
`docs/load_test.md`.

| Step (events/s) | Spark worst | Spark files over 30 s | Spark CPU mean / memory | Poller worst | Poller files over 30 s | Poller CPU mean / memory |
|---|---|---|---|---|---|---|
| Today (26) | 6.5 s | 0 | 0.35 / 1,340 MiB | 5.0 s | 0 | 0.01 / 25 MiB |
| Flash sale (59) | 6.3 s | 0 | 0.23 / 1,385 MiB | 5.1 s | 0 | 0.00 / 25 MiB |
| Triple (79) | 8.8 s | 0 | 0.22 / 1,399 MiB | 5.3 s | 0 | 0.03 / 25 MiB |
| Triple + flash sale (176) | 6.7 s | 0 | 0.20 / 1,396 MiB | 5.7 s | 0 | 0.01 / 25 MiB |
| 400 | 32.5 s | 13 of 900 | 0.72 / 1,135 MiB | 7.6 s | 0 | 0.06 / 26 MiB |
| 800 | 57.0 s | 1,127 of 1,781 | 1.05 / 1,154 MiB | 7.6 s | 0 | 0.10 / 26 MiB |
| 1,600 | not run | | | 7.4 s | 0 | 0.36 / 28 MiB |

- **Where Spark breaks:** between 176 and 400 events per second for "every file within 30 s";
  at 800 per second it fails with either 50 or 200 files per batch.
- **Where the poller breaks:** not reached. It held at 1,600 events per second (61 times
  today). The test stopped there because of the laptop's free disk (932 MB), not the poller
  or the generator. The generator achieved every rate asked.
- **Restarts:** Spark takes 16 to 20 s from start command to resumed stream (checkpoint on a
  Docker volume; 98 s on the OneDrive folder). The poller's first batch came 2 s after it
  started watching.

## Flip point

**Not on this laptop's numbers.** The poller is faster, smaller and simpler at every rate we
could test, up to 61 times today's traffic. Spark would become the right choice when one of
these becomes true, not at a volume we measured:

- the feed moves to a **queue with partitions** (the Kafka stretch), where Spark's
  source tracks each partition's position in its checkpoint and the poller would need
  that written by hand;
- the work needs **state across batches**: windowed joins, sessions, deduplication over a
  time window, which Spark does with its state store and the poller does not do at all;
- the volume needs **more than one machine**. A single Python process will hit a ceiling
  somewhere above 1,600 events per second; we did not reach it, so the exact number is
  unknown.

## What survives tripling, and what survives a swap to a queue

**Tripling: everything survives, as it is.** Triple, and triple in a flash sale (176 events
per second), stayed within 30 seconds on both designs, with no setting changed (table above).

**A swap to a queue: everything after the read survives, and this is now proven, not only
reasoned.** The stretch was built and run on 20 Dec 2026 against a Kafka-API topic, with three
hard kills and a re-upload, and stayed balanced (ADR 06). The run found one thing that reading
the code had missed: a feed batch can arrive in two micro-batches, so the per-file record had
to add up instead of being inserted once.

| Part | On a queue (built and run, ADR 06) |
|---|---|
| Cleaning rules (`kloudkart/clean.py`), business key, scoreboard rule, SQL tables, rebuild | **Unchanged.** They take rows and a batch id, and do not care where the rows came from. |
| Batch writer (`kloudkart/sink.py`) | **One clause changed, one statement added**: a file name met again adds to its `processed_files` row, and a topic batch records where it ended in `topic_offsets`. |
| The reader in `stream_events.py` | **Changes**: Spark's Kafka source (`kloudkart/topic.py`) instead of the text file source. The `batch_file` header gives the file name, and the message timestamp the landing time. |
| Archiving landed files | **Goes away.** The broker keeps messages for its retention period (7 days) instead. |
| Reconciliation | **New entry point**, `reconcile_topic.py`: messages per `batch_file` on the topic instead of lines on disk. The database side and every check are shared. |
| Freshness alert | **Changed, built and run**: for a topic stream it measures how long ago the oldest unread message was sent, from the position the job keeps in the database. It fired and cleared on a live feed (ADR 06). |
| Where the job's position is kept | Spark's checkpoint, per partition, and a copy in `topic_offsets` written in each batch's transaction. No consumer group exists on the broker. A lost checkpoint is recovered as in drill 2 (ADR 04, part 2), with `RESUME_FROM`, so the new stream starts exactly where the old one stopped. |
| The plain-Python poller | Would need its own offset tracking, written by hand. This is the main reason Spark gains ground on a queue (flip point above). |

## Decision

**Spark is not justified by today's volume, nor by triple.** On speed, memory and simplicity
the plain poller wins: the same correctness (the same SQL, the same reconciliation, which
balanced across both designs), a fiftieth of the memory, and no sign of a limit at 61 times
today.

What we run: the Spark job stays the job of record for this lab, because the brief asks for
a real streaming query and because it is ready for the queue. The poller is kept, tested and
documented as the **recommended production design at today's volume**: if Kloud Kart had to
pick one program to run on one small machine tomorrow, it should be the poller.

## Consequences

- **What Spark costs even when it is the right choice:** about 1.3 GB of memory held while
  idle, 16 to 20 s per restart, a Java runtime, and more to learn and run than a 96-line
  program. On a slow shared folder its listing and checkpoint costs made it miss 30 seconds
  at 400 events per second.
- **What the poller costs:** restart safety, back-pressure and any later switch to a queue
  are written by hand (today: 96 lines, plus the shared cleaning and batch writer).
  It cleans with a Python twin of the Spark rules, so a rule change must be made in both;
  a container test checks that they agree on 28 cases.
- **Cost if this decision is wrong:** if the feed grows past what one Python process can do,
  freshness slips. The freshness alert would show it within a minute, and the Spark job,
  already built and tested on the same tables, can take over by stopping one program and
  starting the other: the reconciliation proved the two can hand over without losing or
  doubling a row.
