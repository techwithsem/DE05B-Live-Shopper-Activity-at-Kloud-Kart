# ADR 0004: How late events are handled

- **Status:** accepted, 20 Dec 2026.
- **Decision owner:** the data engineer on the Kloud Kart live feed.

## Context

An event can land long after it happened: a phone offline on a bus, an app that sends its
queue later. Run 1 (first copies only, `docs/evidence/feed_profile_run_1.md`):

| Landing minus event time | Lines |
|---|---|
| In the future | 1 |
| 0 to 30 s | 63,393 |
| 30 s to 2 min | 727 |
| 2 to 30 min | 2,106 |
| **30 min to 2 h** | **0** |
| 2 to 31 h | 272 |
| Over 31 h | 0 |

The scoreboard is per minute of **event** time, so a late event belongs to a minute that may
already be on Nana's screen. Finance wants a day's purchases to be complete.

## Decision

- **Every event counts in the minute it happened, however late it lands.** The scoreboard
  upsert adds it to that minute's row, which may be hours old.
- **A late flag, not a cut-off.** `events.is_late` is true when the event landed more than
  30 minutes after it happened (`LATE_AFTER_MINUTES`, default 30). In run 1 that is the
  272 events 2 to 31 hours late.
- **30 minutes** sits in the empty gap between 2-to-30-minute stragglers and hours-late
  events, so the flag does not depend on the exact number: anything from 30 minutes to
  2 hours gives the same 272 rows.
- No Spark watermark: the job keeps no state in Spark (ADR 0002), so there is nothing to
  expire.

## Alternatives considered

| Option | Why not |
|---|---|
| Drop events later than N minutes (watermark) | Finance's day would be short by the 272 hours-late events: real purchases among them. Nana's numbers would be wrong with no trace. |
| Quarantine late events | They are not bad data. Quarantine is for rows we cannot trust. |
| Count late events in the minute they **landed** | The per-minute view would show traffic when it did not happen. A promotion's effect would smear into later minutes. |
| A Spark windowed aggregation with a watermark | Keeps state in the checkpoint, which makes drill 2 (a scoreboard change) much harder and still drops very late events. |

## Consequences

- **Good:** the scoreboard always equals a recount of `events` (`reconcile.py` checks every
  cell), and a day's totals are complete once its late events have landed.
- **Cost:** a past minute can still change. A screenshot of 10:00 taken at 10:05 may differ
  from the same minute at 14:00. The memo to Nana says so.
- **Good:** lateness is measured against the file's landing time (its own timestamp), not
  the time the job read it. A job outage therefore never makes events look late.
- **Cost if wrong:** if events can arrive more than about a day late, a "final" daily report
  sent the next morning would still change. In run 1, no event was more than 31 hours late.
  Finance should take the day's numbers after 2 days, or re-run the query.
