# ADR 06: Swapping the landing folder for a queue (the stretch)

- **Status:** accepted, 20 Dec 2026. The swap is built and proven; the recommendation is
  **not to make it yet** (see the end).
- **Decision owner:** the data engineer on the Kloud Kart live feed.
- **Proof run:** 20 Dec 2026, 18:35 to 18:45 UTC, and a check of the final code at 19:01. Spark container pinned to 2 CPUs and 4 GB
  (1.15 GiB used in a sample taken after the run); one Redpanda v26.2.3 broker speaking the Kafka API (1 CPU,
  1.5 GB, from the course's compose file, `--profile kafka`). Raw records:
  `docs/evidence/runs_20261220/kafka/`.

## Context

Today the web team writes CSV files into a folder and the job lists the folder every 5
seconds. Nana does not need a queue. She asked what a swap would cost if she ever wanted one,
because she has been burned by rework (reading chapter 18). Four questions decide it: what
changes in the job, where the job's position in the stream is kept, what the number of
partitions means, and how long the broker keeps messages.

The generator can publish the same feed to a topic (`--sink kafka`): one message per CSV row,
keyed by `session_id`, with the file name the batch would have had in a `batch_file` header.

## Decision

**The same job reads the topic when its stream name starts with `kafka_`** (`STREAM_NAME=kafka_v1`).
Only the reader changes:

| Part | Folder | Topic | Changed? |
|---|---|---|---|
| Reader | `readStream.format("text")` on the folder | `readStream.format("kafka")`, `jobs/kloudkart/topic.py` | **yes**, about 50 lines of code, half of them comments |
| A line's text, batch name, arrival time | file line, file name, file time | message value, `batch_file` header, message timestamp | **yes**, mapped to the same 3 columns |
| Cleaning, quarantine, business key, scoreboard, every table and SQL file | `clean.py`, `sink.py`, `jobs/sql/` | the same | no |
| One file record per batch | inserted once | adds up: one feed batch can arrive in two micro-batches, and a re-upload re-sends its name | **yes**, one SQL clause (ADR 02, step 7) |
| Archiving processed files | `cleanSource=archive` | not needed: the broker keeps messages | gone |
| Reconciliation | lines on disk against `processed_files` | messages on the topic against `processed_files` (`reconcile_topic.py`), with the same checks | **yes**, a new 60-line entry point |
| Freshness alert | oldest waiting file | would need the consumer lag instead | **not built** |

The stream name alone decides the source, so a stream and its source can never disagree,
and each stream is reconciled against its own source. The proof ran in its own database, `kloudkart_kafka`,
because the generator's ids come from the cohort seed: a topic run would otherwise have
repeated today's ids inside Nana's live tables.

### Offsets and consumer groups: where the position lives

Spark keeps its position, one offset per partition, **in its checkpoint only**
(`checkpoints/kafka_v1/offsets/N`). It does not commit offsets to the broker: `rpk group
list` showed **no consumer group** after the run. That is the same place as the folder's
position, so the same rules hold: never delete a checkpoint, and the start-up guard still
refuses a checkpoint that is behind the database. If a checkpoint is lost, the broker cannot
say where the job was. The recovery is drill 2's: start a new stream name. With
`startingOffsets=earliest` it re-reads everything the broker still keeps, and the business key
turns all of it into duplicates. That is safe but slow: a full week at today's 26.2 events
per second is about 15.8 million messages to re-read (arithmetic, not measured). Recording
each partition's last offset in `processed_batches`, in the same transaction, would let a new
checkpoint start exactly where the old one stopped. **Not built.**

### Partitions: ordering and scale

The topic has **3 partitions**, and the generator keys messages by `session_id`. A session's
events stay in order inside one partition, but there is no order across partitions. The job
does not depend on arrival order: it counts by event time and de-duplicates by key. Spark
reads one task per partition per batch, so 3 partitions keep both of the container's 2 CPUs
busy. More partitions allow more readers later, but adding partitions moves sessions to
other partitions, so ordering within a session breaks at that moment. The limit today is the
database transaction per batch (`docs/load_test.md`: the folder job slipped at 400 events
per second), not the reader.

### Retention

The broker keeps messages for **7 days** (`retention.ms` = 604,800,000, Redpanda's
default). After that a replay is impossible. If the job is stopped for longer than that, the
offsets in its checkpoint point at deleted messages, and `failOnDataLoss=true` stops it
loudly instead of skipping them. The folder keeps every file forever in its archive. A topic
does not: the "feed is evidence" rule would need an archive of its own (raised retention or
a copy to cheap storage).

## Proof

| Test | Result |
|---|---|
| Live feed, 5 minutes, `--sink kafka` | 99 batches, 7,805 messages (2,660 + 2,612 + 2,533 by partition) |
| Three `kill -9` during the feed | Kills 1 and 2 landed just after a batch; kill 3 landed mid-batch (batch 24 planned, not written). After the restart, batch 24 was re-run and applied once (116 lines). |
| Reconciliation after the kills | **balanced**: 7,805 = 7,640 written + 57 duplicates + 108 quarantined; scoreboard equals a recount |
| Latency, normal running (30 batches before the first kill) | median 4.3 s, p95 7.0 s, worst 7.7 s: **the 30 s target held** |
| Latency, whole run including 3 kills | median 28.8 s, p95 82.2 s, worst 93.4 s; 48 of 99 over 30 s. Each restart took 33 to 74 s to the first batch. |
| Re-upload onto the topic: the same 20 files (1,597 lines) sent twice | First send: +1,563 events. **Second send: 0 written**, 1,578 duplicates, 19 quarantined again; events (9,203) and all four scoreboard totals (7,764 / 1,170 / 269 / 368) **unchanged** |
| Reconciliation after the re-upload | **balanced**: 10,999 messages = 9,203 written + 1,650 duplicates + 146 quarantined |
| The final code, after the run | The run above used a separate `SOURCE=kafka` switch; it was then replaced by the stream name alone (`STREAM_NAME=kafka_v1`). The final code resumed the same checkpoint at 19:01, read one more minute of feed (1,622 messages) and reconciled **balanced**: 12,621 messages = 10,794 written + 1,656 duplicates + 171 quarantined (`reconcile_kafka_final_code.log`). |
| Tests | `test_topic.py` (message to line, missing header, empty message, both readers give the same columns), `test_reconcile_streams.py`, `test_sink.py` (a batch split in two is recorded once) |

## Alternatives considered

| Option | Why not |
|---|---|
| Swap now | Nothing is broken that a queue fixes. The folder job holds the target at up to 176 events per second (`docs/load_test.md`), about 7 times today's average. A swap adds a broker to run, monitor and back up, plus a new freshness alert and an evidence archive. |
| Never build it | Then the cost of a swap would be a guess. Building it showed the guarantees carry over, and found the two real costs: one SQL change (split batches) and no consumer group. |
| Also commit offsets to a consumer group | Two sources of truth that can disagree. The checkpoint plus the database's batch claim already give exactly-once results. Offsets in the database (above) would be the better second copy. |
| A managed Kafka service instead of running Redpanda | Fewer servers to look after, but a monthly bill and a network hop for a feed of 26 events per second. Worth pricing only if the swap is made. |

## Consequences

- **Good:** a swap is a new stream name (`STREAM_NAME=kafka_v1`), not a rewrite. The
  tables, the SQL and every rule about bad rows and duplicates carry over unchanged, proven
  under kills and a re-upload.
- **Cost:** the topic job is not in daily use, so it can drift. `test_topic.py` runs in CI
  (`.github/workflows/checks.yml`) to catch most of that.
- **Cost if wrong:** if the shop does move to a queue and this design is wrong, the risk is
  retention: a job down for more than 7 days would lose messages that were never read.
  `failOnDataLoss` makes that loud, not silent, and the runbook's first step is to raise
  retention before any planned downtime.

## Recommendation (20 Dec 2026)

**Keep the folder.** Make the swap only when one of these happens:

1. the web team's storefront can publish to a broker itself, so the files disappear;
2. a second team needs the same live feed (fraud checks, recommendations): a topic serves
   many readers without copying files;
3. the load test shows the folder job missing the 30 s target at the traffic actually
   expected.

**Review date: 31 March 2027**, after the holiday peak, with that peak's real traffic.
