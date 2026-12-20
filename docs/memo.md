# Memo: the live shopper numbers

**To:** Nana Adjei, Head of Operations, Kloud Kart · **From:** Data engineering ·
**Date:** 20 December 2026

**In short:** a re-upload or a crash cannot double the live numbers, they are ready to look
at within seconds, and the setup has room for three times today's traffic, flash sales
included.

## Can a re-upload double the numbers? **No.**

We re-sent 298 earlier files under new names, 43,027 rows already seen: **0 events added,
and the scoreboard moved by 0.** Each event is recognised by its id and its content together,
and the scoreboard only counts events that are new. After every test, a check accounts for
every row: stored, recognised as a copy, or set aside with its reason. It has always
balanced; the latest covered 16,110 files and 1.4 million rows. Forced stops and one power
cut lost nothing and counted nothing twice. One trap: the shop's event ids are not unique on
their own, and trusting them alone would have thrown away 3,196 real flash-sale events.

## Is it the right size? **Yes, today and at three times today.**

On one ordinary laptop, limited to 2 processor cores and 4 GB of memory, against the promise
of rows ready within 30 seconds:

| Traffic | Events per second | Typical wait | Slowest file |
|---|---|---|---|
| Today | 26 | 3.3 s | 6.5 s |
| Three times today, in a flash sale | 176 | 3.4 s | 6.7 s |
| Fifteen times today | 400 | 16.5 s | 32.5 s: 13 of 900 files late |

A simpler program we also built kept the promise up to sixty times today's traffic on a
fiftieth of the memory: if one small machine must run it, choose that one. We also ran the
system from a message queue instead of files: the same guarantees, under 8 seconds. **We
advise not switching yet**, as a queue keeps events for only 7 days unless we pay for more.
Look again on 31 March 2027.

## What you will notice

- **New: "carts but no checkouts".** Per category, the last 15 minutes' purchases per 100
  cart adds sit beside the usual rate, flagged below half of usual: the kind of drop behind
  last month's missed promotion, visible while it happens.
- **The scoreboard now splits by device and counts the items bought.**
- **A past minute can still change.** 0.4% of events arrive hours late and count in the
  minute they happened, so a day is final two days later.
- **About 1.4% of rows are set aside with a reason, never silently dropped.** 0.8% have no
  readable price; revenue reports say how many.
- **If the numbers go stale,** the on-call engineer is emailed within about 45 seconds, and
  again when they recover.

## What we could not verify

- **Finance's totals:** we had none to compare. First step: run both for one real day.
- **Real traffic:** every number comes from the web team's feed simulator.
- **Long runs:** the longest unbroken run was about an hour.
- **The machine:** when the laptop's battery ran out, nothing raised an alarm. It needs a
  machine that stays on.
