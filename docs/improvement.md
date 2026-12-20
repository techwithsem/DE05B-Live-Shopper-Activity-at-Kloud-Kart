# Improvement: "carts but no checkouts", live, per category

**Built, tested and running.** Last month Nana missed a promotion where shoppers kept adding
to carts but stopped buying. This improvement shows that signal while it happens.

## What it does

A database view, `cart_to_purchase_live` (`jobs/sql/004_cart_to_purchase.sql`), gives one
row per category:

| Column | Meaning |
|---|---|
| `cart_adds`, `purchases` | In the last 15 minutes of event time |
| `purchases_per_100_cart_adds` | The live rate |
| `usual_per_100_cart_adds` | The same category over the past 7 days, without the last 15 minutes |
| `carts_without_checkouts` | **True** when there were at least 20 cart adds and purchases are under half of what the usual rate predicts |

Nana's analyst runs it as query 5 in `jobs/sql/002_queries.sql`. The job creates or
updates the view on every start.

## Why it is built this way

- **It reads only the scoreboard,** about 16 rows per minute (4 categories, 4 devices since
  drill 2), so it costs almost nothing to
  refresh every few seconds, even in a flash sale. It also inherits the scoreboard's
  guarantees: re-uploads and replays never inflate it (ADR 03).
- **15 minutes:** on today's normal feed a category gets 558 to 800 cart adds in 15 minutes,
  and 20 to 26 of every 100 become purchases (scoreboard, 07:04 to 07:14 UTC, 20 Dec). That
  is plenty to judge. Quieter hours of a real day will have far fewer, and 15 minutes keeps
  the judgement steady then too.
- **At least 20 cart adds:** a quiet category with 3 cart adds and 0 purchases is not news.
- **Under half of usual:** a promotion can change the rate a little. Half is the "something
  is broken" line: a payment page failing, a price wrong at checkout, an out-of-stock item.
- **Late events count where they belong** (ADR 04), so a minute's rate can still improve
  when late purchases arrive. The flag can clear by itself.

## Evidence

- **Test** (`jobs/tests/test_cart_to_purchase.py`, in the container): with a usual rate of
  40 per 100 cart adds, the last 15 minutes give:
  - Fashion, 3 purchases from 30 cart adds (10 per 100): **flagged**;
  - Groceries, 12 from 30 (40 per 100): not flagged;
  - Appliances, 0 from 10: not flagged, because there are too few cart adds to judge.
- **Live output** on the running feed: see the end of this file.

## Limits

- It knows nothing about promotions themselves. It compares with the past 7 days, which
  include normal days. A promotion that genuinely lowers the rate by more than half (for
  example "add to cart to see the price") would flag.
- It is a view to look at, not an alert. Wiring it to the same email as the freshness alert
  is a small next step: the alert program would run this query every minute.

## Live output

Taken at 07:29:13 UTC on 20 Dec 2026, just after the load test's today and flash-sale
steps. The feed's own funnel is steady, so nothing is flagged, as expected:

| Category | Cart adds | Purchases | Per 100 cart adds | Usual per 100 | Flag |
|---|---|---|---|---|---|
| Appliances | 603 | 151 | 25.0 | 23.6 | no |
| Fashion | 585 | 128 | 21.9 | 22.0 | no |
| Groceries | 591 | 116 | 19.6 | 19.6 | no |
| Phones and Accessories | 909 | 212 | 23.3 | 23.2 | no |

The generator cannot simulate a checkout failure, so the flag turning on is shown by the
test above, not by the live feed.
