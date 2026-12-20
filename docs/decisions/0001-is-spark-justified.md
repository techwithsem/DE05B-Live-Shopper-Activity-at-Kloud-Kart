# ADR 0001: Is Spark justified at this volume?

- **Status:** draft, written before any measurement (20 Dec 2026). Each `___` is a number
  still to measure, so the blanks are the measurement plan.
- **Decision owner:** the data engineer on the Kloud Kart live feed.

## My guess before measuring (20 Dec 2026)

Today's feed looks small: one file of 40 to 120 rows every 3 seconds. A plain Python
program that checks the folder every few seconds and writes with PostgreSQL's `COPY` should
keep up with it, and with three times it, on one ordinary machine. If Spark earns its place
here, I expect it to be for safe restarts and a later switch to a queue, not for speed.

## Context

- **Today's volume (measured):** the normal feed delivered **26.2 events per second**
  (31,485 rows in 20 minutes, from the generator's own count in
  `docs/evidence/feed_run_1_generator.log`). A flash sale: ___ events per second.
- **Target:** a file's rows can be queried within 30 seconds of the file landing.
- **Machine:** Spark container pinned to 2 CPUs and 4 GB. PostgreSQL 16 in its own
  container, not pinned. Host: ___ (CPU model, cores, memory).
- **Constraint:** no cloud budget. Everything runs on one ordinary machine.

## Options

1. **Spark Structured Streaming** (built and running): reads new files every 5 seconds,
   one PostgreSQL transaction per micro-batch, with a checkpoint for restarts.
2. **A plain Python poller** (to be built and run): every 5 seconds, list the folder, read
   the new files with the `csv` module, and write them with the **same** SQL as option 1.
   It remembers which files it has done in PostgreSQL, in the same transaction.
3. **A poll every minute**, as the developer suggested. Rejected without running it: a file
   that lands just after a poll waits up to 60 seconds, which already breaks 30 seconds.

## The numbers

Same machine, same limits, same feed. Each step runs 5 minutes.

| Step | Rate asked (events/s) | Tool | Rate achieved | Median latency (s) | p95 (s) | Worst (s) | CPU | Memory |
|---|---|---|---|---|---|---|---|---|
| Today | 26 | Spark | ___ | ___ | ___ | ___ | ___ | ___ |
| Today | 26 | Poller | ___ | ___ | ___ | ___ | ___ | ___ |
| Flash sale | ___ | Spark / Poller | ___ | ___ | ___ | ___ | ___ | ___ |
| Triple | ___ | Spark / Poller | ___ | ___ | ___ | ___ | ___ | ___ |
| Triple + flash sale | ___ | Spark / Poller | ___ | ___ | ___ | ___ | ___ | ___ |
| Higher steps, until freshness breaks or the generator stops keeping up | ___ | both | ___ | ___ | ___ | ___ | ___ | ___ |

- Where Spark breaks: ___ events per second, or "the generator topped out at ___ first".
- Where the poller breaks: ___ events per second.

## Flip point

The answer changes at about ___ events per second, because ___.

## Decision

___ (to be written from the numbers above, not before).

## Consequences

- **What Spark costs even when it is the right choice:** start-up time of ___ seconds,
  ___ GB of memory held while idle, more to learn and more to run than a 200-line program.
- **What the poller costs:** restart safety, back-pressure (`maxFilesPerTrigger`) and the
  later switch to a queue all have to be written by hand.
- **Cost if this decision is wrong:** ___.
