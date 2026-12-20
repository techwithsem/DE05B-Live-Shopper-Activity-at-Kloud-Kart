# Memo: the live shopper numbers

**To:** Nana, Head of Growth, Kloud Kart
**From:** Data engineering
**Date:** 20 December 2026

## In one line

The live numbers are now safe from re-uploads, arrive within seconds, and the setup has
room for three times today's traffic, flash sales included.

## 1. Can a re-upload double the numbers? **No.**

We tested exactly what worried you. An earlier day's 298 files were sent again under new
names: 43,027 rows the system had already seen. Result:

- **Raw events:** 0 rows added. Every event is recognised by its id and its content
  together, so a copy is recognised even under a new file name.
- **Live scoreboard:** moved by 0. It only ever counts events that are new.
- **The check:** a reconciliation, run after every test, accounts for every single row of
  every file: stored, recognised as a copy, or set aside with its reason. It has balanced
  every time (latest: 2,988 files, 302,086 rows).

Two related protections:

- If the processing program crashes halfway, nothing is stored twice or lost. We crashed it
  on purpose in the middle of its work; it repeated the unfinished step once on restart and
  the books balanced.
- The shop's event ids are **not unique on their own**: a later run of the website's feed
  reused old ids for new events. Using the id alone would have thrown away 3,196 real
  flash-sale events. Using the id plus the content keeps them.

## 2. Is it the right size? **Yes, today and at three times today.**

Measured on one ordinary laptop, with the processing limited to 2 processor cores and 4 GB
of memory, three minutes per step. The promise is "rows can be looked at within 30 seconds".

| Traffic | Events per second | Typical wait | Slowest file | Within 30 s? | Processor use (of 2 cores) |
|---|---|---|---|---|---|
| Today | 26 | 3.3 s | 6.5 s | yes, every file | 0.35 on average |
| Flash sale | 59 | 3.6 s | 6.3 s | yes, every file | 0.23 on average |
| Three times today | 79 | 4.2 s | 8.8 s | yes, every file | 0.22 on average |
| Three times today, in a flash sale | 176 | 3.4 s | 6.7 s | yes, every file | 0.20 on average |
| Fifteen times today | 400 | 16.5 s | 32.5 s | 13 of 900 files late | 0.72 on average |
| Thirty times today | 800 | 35.7 s | 57.0 s | no | 1.05 on average |

There is a simpler version of the same program, with the same checks, which we also built
and measured. It stayed within 30 seconds for every file up to **sixty times** today's
traffic (1,600 events per second, slowest file 7.4 s), using a fiftieth of the memory. Our
advice is to run that simpler version if the business ever has to pick one program on one
small machine; the current one is better placed if events later arrive through a message
queue.


## 3. What you will notice

- **A past minute can still change.** A phone that was offline sends its events later. We
  count each event in the minute it happened, so 10:00 may gain a few views after 10:05. In
  our test data, 0.4% of events arrived 2 to 31 hours late. Finance's day is complete
  about two days later.
- **Some rows are set aside, never silently dropped.** About 1.4% of rows: impossible
  quantities (0 or negative), unreadable times, rows cut short, and copies sent under an
  old id. Each is kept with its reason, and can be counted any time.
- **Purchases without a price** still count as purchases. About 1 in 125 rows (0.8%) has a
  placeholder price ("N/A", "GHS 240.00"). Revenue reports show how many purchases had no
  readable price instead of guessing.
- **New: "carts but no checkouts".** For each category, the last 15 minutes' purchases per
  100 cart adds sit next to the usual rate, with a flag when purchases fall under half of
  usual. That is last month's missed promotion problem, shown while it happens.
- **New: the scoreboard by device, with units bought.** Each minute and category is now
  split by device (Android, iPhone, desktop, mobile web), and shows the number of items
  bought, not only the number of purchases. The whole day so far was recounted under the
  new layout. The switch paused the scoreboard for about 5 minutes on 20 December. No
  event was lost or counted twice: every row was checked afterwards.
- **If the system stops,** the on-call engineer gets an email within about 45 seconds,
  and one more when it is back.

## 4. What we could not verify

- **Real traffic.** Every number comes from the course's simulated feed, not from the live
  website. Real traffic may have more files, bigger files or new kinds of mistakes.
- **Long runs.** The longest continuous test was 10 minutes, and the whole session a few
  hours. A full day, or a full week, has not been run.
- **The laptop itself.** All tests ran on one laptop on the charger. A sleeping laptop, a
  full disk or a reboot stops the numbers; disk space on that laptop is very low today
  (about 1 GB free) and must be freed before relying on it.
- **Real promotions.** The simulated feed always converts carts at the same rate, so the
  new "carts but no checkouts" flag has been proven with a test, not by a real failed
  promotion.
- **Where the simpler version breaks.** It did not break at 60 times today's traffic; we
  stopped testing there because the laptop's disk was nearly full, not because of the
  program.
- **The database's own share of the machine** was not measured separately during the tests.
