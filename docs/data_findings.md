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

## 1. Defects, and what the job does with each

| # | Finding (count in run 1) | What the job does | Why |
|---|---|---|---|
| 1 | **11 spellings of 3 event types**: `view`, `product_view`, `View`, `PAGE_VIEW`; `add_to_cart`, `cart_add`, `AddToCart`; `purchase`, `PURCHASE`, `Purchase`, `checkout` | Mapped to `view`, `add_to_cart`, `purchase` | One spelling per action, or the scoreboard splits a category's purchases over four rows. |
| 2 | **`checkout` is a purchase** (309 lines) | Counted as `purchase` | In the funnel it sits exactly where the other purchase spellings sit: after `add_to_cart` (151) or `view` (137), never before a cart add. |
| 3 | **Category spellings**: `Phones and accessories` (80), `phones & accessories` (70), `fashion` (68), `Groceries ` with a trailing space (58), `PHONES AND ACCESSORIES` (52) | Mapped to the 4 real categories | Same reason as 1. |
| 4 | **4 time layouts**: `yyyy-mm-dd hh:mm:ss` (53,300), ISO with `+00:00` (8,590), epoch milliseconds (3,656), `dd/mm/yyyy hh:mm` (1,054) | All read, as UTC | All four have the same median lateness (13 to 42 s), so they are the same clock in different layouts. The `dd/mm` layout has no seconds, hence its higher median. |
| 5 | **Unreadable times**: empty, `not_a_date`, `0000-00-00 00:00:00`, `2026-13-45 99:99:99` (192 first copies) | Quarantined, reason `bad_event_time` | An event with no time cannot go into a minute of the scoreboard. |
| 6 | **Quantity 0 or negative** (345 first copies) | Quarantined, reason `bad_quantity` | Nobody buys -2 phones. These rows are kept, with their text, for the shop's engineers. |
| 7 | **Cut-short lines**: 4 to 11 fields instead of 12 (158 lines) | Quarantined, reason `cut_short` | The tail of the line is lost; guessing it would invent data. |
| 8 | **No header line** (23 files) | The first line is read as data | The file is read as plain text and split by position, so no row is lost to a missing header. |
| 9 | **An extra `ab_variant` column** (20 files, 1,353 lines) | Kept as `ab_variant` | Extra information, not an error. It is the 13th field, so the first 12 stay in place. |
| 10 | **Prices in pesewas** (`GHp`, 741 lines), e.g. `1250` meaning GHS 12.50 | Divided by 100 | Same product, same price, once converted. |
| 11 | **Price placeholders**: empty (179), `GHS 240.00` (111), `1,240.00` (84), `N/A` (81), `null` (78) | The event is kept, `unit_price` is empty | The event still happened and counts on the scoreboard. Finance's query counts `purchases_without_price` separately instead of guessing. `GHS 240.00` and `1,240.00` sit on 26 to 29 different products each, so they are fixed placeholders, not real prices. |
| 12 | **Rare product ids** 50016 to 59940 (193 ids, 207 lines), next to the 26 real ids 9001 to 9026 | Kept as they are | Not in the catalogue, but the category and the action are valid, so the scoreboard is right. A product report would show them as unknown products. |
| 13 | **City with `, Greater Accra` appended**, on every city including Lagos (143 lines) | The part before the comma is kept | `Lagos, Greater Accra` cannot be true: the suffix is noise, not a region. |
| 14 | **Exact copies in the same file** (336 lines) | Second copy: `duplicate` | Same id, same content: one event. |
| 15 | **Re-uploaded files**: 298 files that are byte-for-byte copies of earlier files, under new names | Every row: `duplicate`. Nothing new reaches `events` or the scoreboard. | The re-upload Nana worried about. Proven in section 3. |
| 16 | **Re-sent copies**: a row repeats another row of its own file under an old event id (290 lines) | Quarantined, reason `resent_copy` | The content is a copy of a row already in the file; only the id is old. Counting it would add an event that did not happen. |
| 16b | **A re-sent copy next to an exact copy of its twin** (found live, file `events_000961`, batch 456 of the load test at 400 events/s): one row twice under id `e-e52c6ae4d0b25`, and the same content under the old id `e-e5e35d7675bb1` | The exact copy now follows its row: both are quarantined as `resent_copy` | The writer's last check found a row with no outcome and stopped the job loudly, with nothing half-written. The fix and a test that reproduces the file came before the restart; batch 456 then committed with the same files and the reconciliation was `balanced`. |
| 17 | **`event_id` is not unique.** A later generator run (same seed) reuses old ids for different events: 6,332 lines with an old id carry content of their own. | The key is `event_id` **plus a fingerprint of the content** (`row_hash`), not `event_id` alone | With `event_id` alone, 3,196 genuine flash-sale events would have been thrown away as duplicates of normal-feed events. See ADR 0003. |
| 18 | **Late events**: 2 to 30 min late (2,106 lines), 2 to 31 hours late (272 lines), nothing in between | Each event counts in the minute it happened; `is_late` is set when it landed over 30 min after it happened | The 30-minute line falls in the empty gap, so no event sits near the edge. See ADR 0004. |
| 19 | **About 2% of files are written in place**, not written under a temporary name and renamed (from the generator's code, `shutil.copyfile`) | `reconcile.py` compares the lines on disk with the lines read, for every file | A file read half-written would show as a mismatch. In every run so far, none did. |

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
