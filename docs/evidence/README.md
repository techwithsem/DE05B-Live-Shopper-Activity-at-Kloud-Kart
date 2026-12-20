# Evidence

Raw outputs of the real runs that the documents quote. All runs took place on 20 Dec 2026,
with times in UTC. The machine was the Spark container, pinned to 2 CPUs and 4 GB, on a
laptop with an Intel i5-8265U and 15.8 GB of memory. The queue stretch added one Redpanda
broker, pinned to 1 CPU and 1.5 GB.

## Write-ups

| File | What it shows |
|---|---|
| [feed_profile_run_1.md](feed_profile_run_1.md) | the raw feed profile behind `docs/data_findings.md` |
| [freshness_alert_demo.md](freshness_alert_demo.md) | the alert firing and clearing, with the inbox |
| [drill2_rehearsal.md](drill2_rehearsal.md) | drill 2 rehearsed without a rule change |
| [drill2_live.md](drill2_live.md) | drill 2 on a live feed, with the rule change |
| [fresh_clone_run.md](fresh_clone_run.md) | the repository cloned from GitHub and run end to end |
| [build_5b.log](build_5b.log) | the Spark image build |

## Raw logs (`runs_20261220/`)

| Files | Quoted in |
|---|---|
| `gen_*.log`, and `feed_run_1_generator.log` above | the feed behind each run: files, rows, rate |
| `latency_*.log` | `docs/latency_report.md` |
| `load_test_spark.log`, `load_test_poller.log` | `docs/load_test.md`, ADR 01 |
| `kill_test_notes.log`, `latency_kill_test.log`, `reconcile_after_kill.log` | `docs/postmortem.md` (drill 1) |
| `restart_after_power_loss_notes.log`, `gen_after_power_loss.log` | `docs/postmortem.md`, addendum |
| `drill1_unannounced_*.log`, `gen_drill1_unannounced.log`, `latency_drill1_unannounced.log` | `docs/postmortem.md`, addendum 2: drill 1 at a moment chosen in secret by `jobs/drill.py`. `record.log` is the script's own record, opened after the recovery; `job_log_excerpt.log` keeps the start and batch lines of the job's log; `alert_service.log` shows the alert crashing and Docker starting it again |
| `test_rows_removed_from_live_tables.log` | `docs/postmortem.md`, addendum 3: the 5 test rows, saved before they were removed |
| `drill2_*_notes.log` | the two drill 2 write-ups |
| `reconcile_after_*.log` | the reconciliations after each test |
| `three_sinks.log` | ADR 02, the three-sink table |
| `fresh_clone/` | `fresh_clone_run.md` |
| `freshness_alert_service.log` | the alert as a service: restart policy, and Docker starting it again after a crash (runbook, section 4) |
| `kafka_resume/` | ADR 06 and the runbook, section 9: the position kept in the database, `kafka_v2` resuming where `kafka_v1` stopped, and the freshness alert on a topic stream. `notes.log` is the timeline (with the laptop's sleep); `gen_feed_*.log` the three one-minute feeds; `snapshot_*.log` the topic's ends against the recorded positions and per-stream totals; `job_log_excerpts.log` the start, resume and batch lines; `alert_kafka_v2.log` and `emails.log` the alert; `reconcile_topic_all.log` the reconciliation |
| `kafka/` | the queue stretch, ADR 06: the live feed onto the topic (`gen_kafka_live.log`), three kills and restarts (`kafka_v1_notes.log`, `stream_kafka_v1_excerpt.log`), latency, the re-upload sent twice (`gen_kafka_replay*.log`, `kafka_reupload_notes.log`), the reconciliations, and the final-code check (`gen_kafka_final_check.log`, `reconcile_kafka_final_code.log`) |

**One edit after recording:** in the generator logs, the `landing :` line showed the local
folder path. It was replaced with `<project folder>` or `<scratch clone>`, for privacy, in
the files and, by a history rewrite on 20 Dec 2026, in every earlier commit too.
`stream_kafka_v1_excerpt.log` and `drill1_unannounced_job_log_excerpt.log` keep only the
start, batch and stop lines of the job's log, with Spark's long offset metadata cut from the end of each line. Nothing else in any
log was changed.

## Commit ids before and after the history rewrite

On 20 Dec 2026 the history was rewritten once: every commit got a message saying what it
changed (they had all been called "submission"), and the local paths above were replaced in
the earlier commits. Nothing else changed: the files of the last commit are byte for byte
the same, and so are every author and date. A log that quotes an old id means the new one.

| Old id | New id | What the commit did |
|---|---|---|
| `b986623` | `6850eaf` | README title |
| `11dc93a` | `68e61fd` | the streaming job, cleaning rules, batch writer and checkers |
| `6ac13dc` | `fbb3eb1` | findings, ADRs, runbook, reports and scoreboard rebuild |
| `97c62bb` | `c05137d` | quarantine exact copies of re-sent rows (batch 456) |
| `16b4bea` | `ba15ba7` | load test, latency and kill-test evidence, memo |
| `d939905` | `ad6693a` | drill 2 rehearsal and the three-sink comparison |
| `cd980fd` | `51d6e50` | the fresh-clone run |
| `a3965a0` | `1a94533` | drill 2 live: scoreboard by device with units |
| `2995266` | `5ce10e4` | post-mortem addendum on the power loss |
| `06ed390` | `a207631` | ADR and SQL renumbering |
| `8013001` | `83a238c` | docs tightened after the hygiene audit |
| `9bdcc85` | `82c4b25` | the Kafka stretch, CI and the alert service |
