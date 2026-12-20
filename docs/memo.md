# Memo: the live shopper numbers

**To:** Nana Adjei, Head of Operations, Kloud Kart
**From:** Data engineering
**Date:** 20 December 2026

**In one line:** the live numbers are safe from re-uploads and crashes, are ready to look at
within seconds, and the setup has room for three times today's traffic, flash sales included.

## 1. Can a re-upload double the numbers? **No.**

We re-sent 298 earlier files under new names: 43,027 rows the system had already seen.

- **Raw events: 0 rows added.** Each event is recognised by its id and its content together,
  so a copy is caught even under a new file name.
- **Live scoreboard: moved by 0.** It only ever counts events that are new.
- **How we know:** after every test, a check accounts for every row of every file. Each row
  is stored, recognised as a copy, or set aside with its reason. It has balanced every
  time. The latest check covered 16,110 files and 1,403,980 rows.

The same holds when the system stops halfway. We stopped it on purpose in the middle of its
work, and once more it lost power when the laptop's battery ran out. Each time it carried on
from where it stopped, and nothing was lost or counted twice.

One trap we found: the shop's event ids are **not unique on their own**. A later run of the
feed reused old ids for new events. Using the id alone would have thrown away 3,196 real
flash-sale events.

## 2. Is it the right size? **Yes, today and at three times today.**

Measured on one ordinary laptop, with the processing limited to 2 processor cores and 4 GB
of memory. The promise is that rows can be looked at within 30 seconds of arriving.

| Traffic | Events per second | Typical wait | Slowest file | Within 30 s? |
|---|---|---|---|---|
| Today | 26 | 3.3 s | 6.5 s | yes, every file |
| Flash sale | 59 | 3.6 s | 6.3 s | yes, every file |
| Three times today, in a flash sale | 176 | 3.4 s | 6.7 s | yes, every file |
| Fifteen times today | 400 | 16.5 s | 32.5 s | 13 of 900 files late |

We also built and measured a simpler version, with the same checks. It stayed within 30
seconds up to **sixty times** today's traffic (slowest file 7.4 s), and used a fiftieth of
the memory. **Our advice:** run the simpler version if Kloud Kart has to pick one program for
one small machine. The current one is the better base if events later arrive through a
message queue instead of files.

## 3. What you will notice

- **A past minute can still change.** A phone that was offline sends its events later, and
  each event counts in the minute it happened. In our test data, 0.4% of events arrived 2 to
  31 hours late, so a day is complete about two days later.
- **About 1.4% of rows are set aside, never silently dropped.** These are impossible
  quantities, unreadable times, cut-off rows and copies under an old id. Each is kept with
  its reason.
- **About 0.8% of rows have no readable price** ("N/A", "GHS 240.00"). Those purchases still
  count. Revenue reports show how many had no price, instead of guessing one.
- **New: "carts but no checkouts".** For each category, the last 15 minutes' purchases per
  100 cart adds sit next to the usual rate. A flag shows when purchases fall under half of
  usual: last month's missed promotion, visible while it happens.
- **New: the scoreboard by device, with items bought.** The day so far was recounted under
  the new layout. The switch paused the scoreboard for about 5 minutes, and nothing was lost
  or counted twice.
- **If the numbers stop being fresh,** the on-call engineer gets an email within about 45
  seconds, and another when they are fresh again.

## 4. What we could not verify

- **Finance's own totals.** We can give a day's purchases and revenue to the event, but we
  had no Finance figures to compare against. The first step: run both for one real day and
  compare.
- **Real traffic.** Every number comes from the web team's feed simulator, not the live website.
- **Long runs.** The longest unbroken live run was about an hour. A full day or week has not
  been run.
- **The machine.** Everything ran on one laptop. When its battery ran out, the system stopped
  for an unknown time with no alarm. It must run on a machine that stays on, with the alert
  running.
- **Where the simpler version breaks.** It did not break at sixty times today's traffic. We
  stopped there for lack of disk space, not because of the program.
