# Evidence

Raw outputs of the real runs that the documents quote. All runs took place on 20 Dec 2026,
with times in UTC. The machine was the Spark container, pinned to 2 CPUs and 4 GB, on a
laptop with an Intel i5-8265U and 15.8 GB of memory.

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
| `drill2_*_notes.log` | the two drill 2 write-ups |
| `reconcile_after_*.log` | the reconciliations after each test |
| `three_sinks.log` | ADR 03, the three-sink table |
| `fresh_clone/` | `fresh_clone_run.md` |

**One edit after recording:** in the generator logs, the `landing :` line showed the local
folder path. It was replaced with `<project folder>` or `<scratch clone>`, for privacy.
Nothing else in any log was changed.
