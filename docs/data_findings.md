# Data findings: what the Kloud Kart feed really contains

**Source:** run 1 of the course generator (cohort seed from `.env`) on 20 Dec 2026, 895
files in `landing/`:

| Part | Files | Data lines | Rate (from the generator log) |
|---|---|---|---|
| Normal feed, 20 min | 398 | 31,485 | 26.2 events/s |
| Flash sale, 10 min | 199 | 35,206 | 58.7 events/s |
| Re-upload (`--replay`) of earlier files under new names | 298 | 43,027 | n/a |

The full profile, with every table, is `docs/evidence/feed_profile_run_1.md`, made by
`jobs/explore_feed.py`. The value tables count first copies only, so the re-upload does not
double them. Every rule below is applied the same way by the Spark cleaner
(`jobs/kloudkart/clean.py`) and its plain-Python twin (`jobs/kloudkart/clean_rows.py`). A
container test checks that the two agree on 28 cases.

## 1. Defects, ranked by danger to revenue

**Ranking.** Each defect is ranked by what it would do to Nana's revenue and purchase
numbers if the pipeline let it through. Defects that would silently change purchases or
revenue come first. Defects that only spoil a side report come last. The `#` is a fixed
number that other documents refer to (for example "finding 16b").

**Categories:**
- **Duplicate:** the same event more than once.
- **Value:** a field in the wrong unit or spelling.
- **Validity:** a value that cannot be true.
- **Structure:** the shape of the file or line.
- **Timing:** when events arrive.

**"How detected"** names the section of `docs/evidence/feed_profile_run_1.md` (made by
`jobs/explore_feed.py`) or the run that showed it.

| Rank | # | Category | Finding (count in run 1) | How detected | Effect on Nana's numbers if uncaught | What the job does |
|---|---|---|---|---|---|---|
| 1 | 15 | Duplicate | **Re-uploaded files**: 298 files that are byte-for-byte copies of earlier files, under new names (43,027 lines) | Profile, "File shape": "byte-for-byte copy of an earlier file", 298 | Every event and purchase in them counted twice: a whole afternoon's revenue doubled, the outage Nana fears | Every row is a `duplicate`; nothing new reaches `events` or the scoreboard (section 3) |
| 2 | 17 | Duplicate | **`event_id` is not unique.** A later generator run (same seed) reuses old ids for different events: 6,332 lines | Profile, "Reused event_id with different content"; then a dry run keyed on the id alone | Keyed on the id alone, 3,196 genuine flash-sale events are thrown away as duplicates: purchases and revenue under-counted, with no error anywhere | Key is `event_id` **plus a content fingerprint** (`row_hash`). See ADR 03 |
| 3 | 10 | Value | **Prices in pesewas** (`GHp`, 741 lines), e.g. `1250` meaning GHS 12.50 | Profile, "currency": 741 lines in `GHp` next to 65,825 in `GHS` | Revenue on those lines 100 times too high | Divided by 100 |
| 4 | 2 | Value | **`checkout` is a purchase** (309 lines) | Profile, "What comes just before a purchase-like event": it follows `add_to_cart` (151) or `view` (137), never comes before a cart add | 309 purchases missing from the scoreboard and from Finance's count | Counted as `purchase` |
| 5 | 1 | Value | **11 spellings of 3 event types**: `view`, `product_view`, `View`, `PAGE_VIEW`; `add_to_cart`, `cart_add`, `AddToCart`; `purchase`, `PURCHASE`, `Purchase`, `checkout` | Profile, "event_type spellings" | Purchases spelt `PURCHASE` or `Purchase` not counted as purchases: under-counted revenue and conversion | Mapped to `view`, `add_to_cart`, `purchase` |
| 6 | 16 | Duplicate | **Re-sent copies**: a row repeats another row of its own file under an old event id (290 lines) | Profile, "Reused event_id with different content": "copies another line of its own file", 290 | An event that did not happen counted again: purchases over-counted | Quarantined, reason `resent_copy` |
| 7 | 16b | Duplicate | **A re-sent copy next to an exact copy of its twin** (found live: file `events_000961`, batch 456 of the load test at 400 events/s) | The writer's own last check ("every row has an outcome") stopped the job | One row with no outcome; a less careful writer could have counted it twice | Both copies quarantined as `resent_copy`; reproduced in a test before the restart, then the batch committed, `balanced` |
| 8 | 14 | Duplicate | **Exact copies in the same file** (336 lines) | Profile, "event_id repeats": "repeat in same file, same content", 336 | The same event counted twice | Second copy: `duplicate` |
| 9 | 11 | Value | **Price placeholders**: empty (179), `GHS 240.00` (111), `1,240.00` (84), `N/A` (81), `null` (78) | Profile, "unit_price values that are not plain numbers"; `GHS 240.00` and `1,240.00` sit on 26 to 29 different products each | Either the load fails, or a placeholder is summed as a real price: wrong revenue | Event kept, `unit_price` empty; Finance's query counts `purchases_without_price` |
| 10 | 6 | Validity | **Quantity 0 or negative** (345 first copies) | Profile, "quantity by event type" | Negative units would reduce revenue and item counts | Quarantined, reason `bad_quantity` |
| 11 | 18 | Timing | **Late events**: 2 to 30 min late (2,106 lines), 2 to 31 hours late (272 lines), nothing in between | Profile, "Lateness (landing minus event time)" | With a cut-off (watermark), the 272 hours-late events would be dropped: the day's purchases short of Finance's | Counted in the minute they happened; `is_late` set over 30 min. See ADR 04 |
| 12 | 4 | Value | **4 time layouts**: `yyyy-mm-dd hh:mm:ss` (53,300), ISO with `+00:00` (8,590), epoch milliseconds (3,656), `dd/mm/yyyy hh:mm` (1,054) | Profile, "event_time shapes" and "Median lateness by time shape" (same clock: medians 13 to 42 s) | Events read with one layout only: 13,300 events without a time, so missing from every minute | All four read, as UTC |
| 13 | 5 | Validity | **Unreadable times**: empty, `not_a_date`, `0000-00-00 00:00:00`, `2026-13-45 99:99:99` (192 first copies) | Profile, "event_time shapes" | A crash, or events put in a wrong or empty minute | Quarantined, reason `bad_event_time` |
| 14 | 7 | Structure | **Cut-short lines**: 4 to 11 fields instead of 12 (158 lines) | Profile, "Fields per data line" | Fields shift into the wrong columns: wrong categories, types and prices | Quarantined, reason `cut_short` |
| 15 | 8 | Structure | **No header line** (23 files) | Profile, "File shape" | A reader that assumes a header loses the first event of each file: 23 events | Files read as text and split by position; no row lost |
| 16 | 19 | Structure | **About 2% of files are written in place**, not under a temporary name and renamed (from the generator's code, `shutil.copyfile`) | Reading the generator's code | A file read half-written loses its last rows without an error | `reconcile.py` compares lines on disk with lines read, for every file. In every run so far, none differed |
| 17 | 3 | Value | **Category spellings**: `Phones and accessories` (80), `phones & accessories` (70), `fashion` (68), `Groceries ` with a trailing space (58), `PHONES AND ACCESSORIES` (52) | Profile, "category spellings" | A category's numbers split over several rows on the scoreboard; per-category totals too low | Mapped to the 4 real categories |
| 18 | 9 | Structure | **An extra `ab_variant` column** (20 files, 1,353 lines) | Profile, "Fields per data line" (13 fields) | A strict 12-field reader would reject 1,353 good events | Kept as `ab_variant`; the first 12 fields stay in place |
| 19 | 12 | Value | **Rare product ids** 50016 to 59940 (193 ids, 207 lines), next to the 26 real ids 9001 to 9026 | Profile, "product_id" | None on the scoreboard; a product report would show unknown products | Kept as they are |
| 20 | 13 | Value | **City with `, Greater Accra` appended**, on every city including Lagos (143 lines) | Profile, "city" | None on revenue; a city report would split cities | The part before the comma is kept |

## 2. Decoys: things that look wrong and are not

| Looks like | Count | Why it is fine |
|---|---|---|
| Empty `customer_id` | 27,883 lines (42%) | Guests. A session is either signed in or a guest from its first event to its last (13,894 signed-in and 10,106 guest sessions, none mixed). Nothing to fix. |
| Lagos, in a Ghanaian shop | 6,787 lines | As common as every other city except Accra. Customers order from Lagos. |
| The time in the file name | every file | It is the writing PC's local time. On this PC that is UTC, so it equals the landing time, but the job never uses it: landing time comes from the file's own timestamp. |
| Empty `session_id` or `product_id` | 251 and 279 lines | The event, its type and its category are still known, so it counts. |

## 3. What the pipeline did with run 1 (measured, 20 Dec 2026)

Spark job `events_v1`, container pinned to 2 CPUs and 4 GB, `local[2]`, over all 895 files
(`reconcile.py events_v1`):

| | Lines |
|---|---|
| Lines read | 110,590 |
| Header lines | 872 |
| Events written | 65,486 |
| Duplicates skipped | 42,828 |
| Quarantined | 1,404 |
| of which `bad_quantity` | 560 |
| of which `bad_event_time` | 319 |
| of which `resent_copy` | 270 |
| of which `cut_short` | 255 |

Result: **`balanced`**. Every line is in exactly one place, the stored events equal the lines
written, the quarantine equals the lines quarantined, and every scoreboard cell equals a
fresh count of the events table. The 298 re-uploaded files added **no** event and moved the
scoreboard by **nothing** (batches 12 to 17: 0 written).

The quarantine counts include the re-upload: a bad row is quarantined again each time it
arrives, so its raw text is kept for every file it came in.
