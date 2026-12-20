# Memo: the live shopper numbers

**To:** Nana Adjei, Head of Operations, Kloud Kart
**From:** Data engineering
**Date:** 20 December 2026

**In one line:** the live numbers are safe from re-uploads and crashes, ready to look at
within seconds, and the setup has room for three times today's traffic, flash sales included.

## 1. Can a re-upload double the numbers? **No.**

We re-sent 298 earlier files under new names: 43,027 rows the system had already seen.
**Raw events: 0 added. Live scoreboard: moved by 0.** Each event is recognised by its id and
its content together, so a copy is caught under any file name, and the scoreboard only counts
events that are new. After every test, a check accounts for every row: stored, recognised as
a copy, or set aside with its reason. It has balanced every time; the latest covered 16,110
files and 1,403,980 rows.

The same holds when the system stops halfway: we stopped it on purpose mid-work, and once it
lost power. Each time it carried on where it stopped, with nothing lost or counted twice.

One trap: the shop's event ids are **not unique on their own**. Trusting the id alone would
have thrown away 3,196 real flash-sale events.

## 2. Is it the right size? **Yes, today and at three times today.**

Measured on one ordinary laptop, limited to 2 processor cores and 4 GB of memory, against the
promise that rows can be looked at within 30 seconds:

| Traffic | Events per second | Typical wait | Slowest file | Within 30 s? |
|---|---|---|---|---|
| Today | 26 | 3.3 s | 6.5 s | yes |
| Three times today, in a flash sale | 176 | 3.4 s | 6.7 s | yes |
| Fifteen times today | 400 | 16.5 s | 32.5 s | 13 of 900 files late |

A simpler version we also built and measured, with the same checks, stayed within 30 seconds
up to **sixty times** today's traffic on a fiftieth of the memory. **Our advice:** if Kloud
Kart must pick one program for one small machine, pick the simpler one.

**If events later arrive through a message queue instead of files:** we tried it. The current
system read the same feed from a queue with a small change, kept every guarantee above
through three forced stops and a re-upload, and stayed under 8 seconds in normal running.
**We advise not to switch yet:** nothing today needs it, and a queue only keeps events for 7
days unless we pay to keep them longer. We suggest looking again on 31 March 2027, after the
holiday peak.

## 3. What you will notice

- **A past minute can still change.** Late events from phones that were offline count in the
  minute they happened; 0.4% arrive 2 to 31 hours late, so a day is complete two days later.
- **About 1.4% of rows are set aside, never silently dropped**, each with its reason.
- **About 0.8% of rows have no readable price.** Those purchases still count; revenue reports
  show how many had no price instead of guessing.
- **New: "carts but no checkouts".** Per category, the last 15 minutes' purchases per 100
  cart adds sit next to the usual rate, with a flag under half of usual: last month's missed
  promotion, visible while it happens.
- **New: the scoreboard by device, with items bought.** The switch paused it for about 5
  minutes; nothing was lost or counted twice.
- **If the numbers stop being fresh,** the on-call engineer gets an email within about 45
  seconds, and another when they recover. The alert restarts by itself if it fails.

## 4. What we could not verify

- **Finance's own totals:** we had none to compare with. First step: run both for one real day.
- **Real traffic:** every number comes from the web team's feed simulator.
- **Long runs:** the longest unbroken live run was about an hour.
- **The machine:** when the laptop's battery ran out, the system stopped for an unknown time
  with no alarm. It must run on a machine that stays on.
