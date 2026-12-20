# ADR 05: The freshness alert

- **Status:** accepted, 20 Dec 2026. Demonstrated firing and clearing (see "Evidence").
- **Decision owner:** the data engineer on the Kloud Kart live feed.

## Context

The promise to Nana is that a file's rows can be queried within 30 seconds of the file
landing. If the job stops, slows or gets stuck, nobody looks at a log: a person has to be
told. During a flash sale the feed doubles, and an alert that fires every minute of the
sale would be muted by lunchtime.

## Decision

A small separate program, `jobs/freshness_alert.py`, in its own container (so it never
takes Spark's 2 CPUs), emails the data on-call address through Mailpit (`--profile alerts`,
inbox on port 8025).

| Choice | Value | Why |
|---|---|---|
| What it measures | **Freshness lag** = now minus the landing time of the **oldest file in `landing/` that is not yet in `processed_files`**. 0 when nothing is waiting. | It measures the promise itself, from outside the job. It works when the job is dead (a job that reports its own health cannot report its own death). A quiet feed has nothing waiting, so it never fires falsely. |
| Threshold | **30 s** | The promise. Normal lag is far below it: median 3.3 s, worst 8.1 s on 200 live files with the chosen setup, and worst 13.0 s even with the checkpoint on the slow shared folder (2 CPUs, 4 GB, `docs/latency_report.md`). |
| Check every | **10 s** | Spark runs a batch every 5 s, so one slow batch is not an incident. 10 s keeps the detection delay short: a dead job is reported 40 to 50 s after its oldest waiting file landed (over 30 s on one check, then again on the next). |
| Fire after | **2 checks in a row** over 30 s | One slow batch, a restart or a single big file does not page anyone. |
| Remind | **every 15 minutes** while it lasts | The on-call person knows it is still broken without being flooded: one email at the start of a flash-sale outage, then four an hour at most. |
| Clear after | **2 checks in a row** under 30 s, one `[RESOLVED]` email | Does not flap between firing and resolved on the edge. |
| Who acts | The data engineer on call. First step: section 4 of `docs/runbook.md` (is the job running? stuck on one batch? slow? database up? disk full?). | Nana's team does not need the first email; they hear about it if it lasts past the first reminder. |

## Alternatives considered

| Option | Why not |
|---|---|
| Alert on "no batch for N seconds" | Fires on every quiet moment of the feed, when nothing has landed. |
| Alert on Spark's own progress events | Silent exactly when the job is dead, which is the case that matters most. |
| Fire on the first check over 30 s | A restart takes 16 s or more before the first batch (`docs/latency_report.md`). The alert would fire on every routine restart. |
| An email on every check while late | 360 emails an hour during an outage. Muted by the second hour. |
| A chat message or SMS | Better for a real team, but needs an account and a secret. Mailpit shows the same behaviour with no secret, and the `send` function is the only part that would change. |

## Consequences

- **Good:** a dead, stuck or slow job is noticed within about a minute, whatever the cause.
- **Cost:** it lists the landing folder every 10 seconds, and it needs the same view of the
  folder as the job.
- **Cost:** it only knows about files that have landed. If the shop stops sending files,
  the lag is 0 and nothing fires. Upstream silence needs a different check (no file for
  N minutes during opening hours), which is not built.
- **Cost if wrong:** a missed alert means Nana watches stale numbers without knowing. A
  noisy alert means it gets muted, which ends the same way. The 2-check rule and the
  15-minute reminder are the two settings to tune first.

## Evidence

A real run on 20 Dec 2026 (UTC): a live 4-minute feed, the job stopped on purpose to force
an outage, then restarted with the runbook's command. Full log and inbox in
`docs/evidence/freshness_alert_demo.md`.

| Time | What happened | Lag on that check |
|---|---|---|
| 07:15:48.1 | Job asked to stop (stop file); stopped at 07:15:51.1 | |
| 07:16:24.8 | First check over 30 s: no email yet | 38.6 s |
| 07:16:34.9 | Second check over 30 s: **FIRING** email delivered, `[FIRING] live shopper data is 49 s behind (events_v1)` | 48.7 s |
| 07:16:44.3 | Job restarted (runbook, section 2); stream resumed at 07:17:04 | |
| 07:17:25.4 | First check back under 30 s: no email yet | 5.9 s |
| 07:17:35.4 | Second check under 30 s: **RESOLVED** email delivered | 3.9 s |

Two emails in total for an outage of 94 s (job stopped at 07:15:51, caught up by 07:17:25). Detection: 43.8 s after the job stopped. No reminder was
sent, because the outage was shorter than 15 minutes. The reminder timing is covered by
`test_freshness_alert.py`.
