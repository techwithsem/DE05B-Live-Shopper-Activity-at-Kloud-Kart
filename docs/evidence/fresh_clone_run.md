# End-to-end run from a clean copy

Date: 20 December 2026 (UTC). This checks that the repository works as pushed, starting
from nothing: no database tables, no checkpoint, no feed files.

## How it was run

- The repository was cloned from GitHub at commit `d939905` into an empty folder outside
  the project. That commit is `ad6693a` since the history was rewritten (see the evidence
  index); its files are unchanged.
- It ran as a separate Docker project (`de05bfresh`). It had its own new database, its
  own new checkpoint volume and its own landing folder, so the day's data in the main
  project was not touched.
- **Settings changed for this run only:**
  - The database container got a different name and different host ports (database 5433,
    Spark UI 4041), so it could run next to the main project.
  - These settings lived in a scratch override file, not in the repository.
- **Machine:** the Spark container pinned to 2 CPUs and 4 GB, `local[2]`, on the same
  laptop (Intel i5-8265U, 15.8 GB).
- **Raw notes:** [runs_20261220/fresh_clone/](runs_20261220/fresh_clone/).

## Steps and results

| Time (UTC) | Step | Result |
|---|---|---|
| 12:10:22 to 12:11:21 | `docker compose up -d --build` | image built, database healthy |
| 12:11 to 12:13 | container tests | **99 passed** in 86.6 s |
| 12:13:37 | streaming job started | "Stream started from {}" (empty checkpoint) |
| 12:14:09 to 12:17:11 | normal feed, 3 minutes | 60 files, 4,718 rows |
| 12:17 | reconcile | **balanced**: 4,776 lines, 4,629 events written, 25 duplicates, 64 quarantined |
| 12:17:48 to 12:18:00 | re-upload of 29 processed files under new names | 29 files |
| 12:18:46 | reconcile again | **balanced**: 89 files, 7,096 lines, events written still 4,629 |
| 12:18:57 | clean stop with the stop file | stopped between batches |

**The scoreboard did not move on the re-upload.**

| Count | Before the re-upload | After the re-upload |
|---|---|---|
| Views | 3,927 | 3,927 |
| Cart adds | 577 | 577 |
| Purchases | 125 | 125 |

The `events` table held 4,629 rows at the end. Every re-uploaded row was recognised as
already stored and skipped as a duplicate (2,287 duplicates in total).

## Not covered here

- This run used the shared folder for `landing/`, as the main project does.
- It did not test the freshness alert or the poller. Both have their own evidence in
  this folder.
