# Run logs

The raw output of every timed run cited in `docs/`. Each log is kept exactly as the run
wrote it, including runs that failed. Unless a line says otherwise, Spark ran in the lab
container at its pinned limits (4 CPUs, 6 GB), and pandas and DuckDB in the 2 CPU / 2 GB
"laptop" container. The `real` line at the end of a log is the wall-clock time of the
whole `spark-submit`.

## Full rebuilds (`docs/runtime_report.md`, tuning steps and targets)

| Log | What it shows |
|---|---|
| `run1_full_spark_defaults.log` | Run 1, Spark defaults. Stopped during March 2025 when the driver lost its connection. |
| `run2_full_tuned.log` | Run 2, first tuning step. Stopped at the same point. |
| `run3_full_tuned_interrupted.log` | Run 3, first attempt, interrupted. |
| `run3_full_tuned.log` | Run 3, complete: 25 min 52 s |
| `run4_full_final.log` | Run 4, the final settings: **21 min 56 s** (Spark UI stages in `docs/evidence/`) |
| `run5_full_two_month_passes.log` | Run 5, two months per pass: 25 min 41 s, slowed by low battery and memory pressure |
| `run6_full_timed_scratch.log` | Run 6, the fair repeat of run 5: **22 min 50 s** |
| `run7_triple_volume.log` | Run 7, three times today's volume. The output stops at 15:27; see the summary below. |
| `run7_triple_volume_summary.log` | Run 7's times and result, rebuilt from the Spark event log: **75 min 47 s**, every count balanced |
| `run7_triple_volume_show_runs.log` | Run 7's table versions and its row count check |
| `dev_build_monthly.log` | First full build on the small development copy |

## One month reprocessed, and checked against the full rebuild

| Log | What it shows |
|---|---|
| `month_2024-12_v3.log`, `month_2024-12_v4.log` | December 2024: 4 min 0 s, then **2 min 54 s** with the final settings |
| `month_2025-11.log`, `month_2025-11_v5.log` | November 2025 before the mid-lab change: 3 min 7 s (17 Dec), 3 min 47 s (18 Dec) |
| `month_2025-11_after_change.log`, `month_2025-11_final.log` | November 2025 after the mid-lab change: 4 min 29 s and 4 min 26 s |
| `month_2025-11_range_1.log`, `month_2025-11_hash_by_day_1.log`, `month_2025-11_range_2.log`, `month_2025-11_hash_by_day_2.log` | November 2025 on 20 December, alternating the two write layouts: range 4 min 57 s and 5 min 3 s, by day 4 min 37 s and 4 min 45 s. Each log's first and last lines say how busy lab 5B was. |
| `month_2025-11_by_day_final.log` | A fifth run, on the final layout: 9 min 42 s. Not used as a measurement: lab 5B used up to 3 of the 6 cores during it. |
| `month_2025-11_layout_files.log` | The files each of those writes added: 34 and 33 with range, 30 and 30 (one per day) by day |
| `layout_by_day_applied.log` | The by-day layout put on the existing tables with `partition_by_day()` from `evolve_tables.py` |
| `compare_2025-11.log`, `compare_2025-11_v5.log`, `compare_2025-11_after_change.log`, `compare_2025-11_hash_by_day.log` | The reprocessed month against the full rebuild: 0 extra and 0 missing rows each time |
| `check_counts_v5.log` | Raw = clean + rejected for every source and month |
| `show_runs.log` | Which run wrote each table version |

## Baselines: pandas and DuckDB (`docs/runtime_report.md`, ADR-001)

| Log | What it shows |
|---|---|
| `baseline_summary.log` | One line per baseline run: data size, seconds, exit code, peak memory |
| `baseline_pandas_s002.log` | Adwoa's script at scale 0.02: finishes (84 s, 1,455 MiB) |
| `baseline_pandas_s005.log`, `baseline_pandas_s010.log`, `baseline_pandas_full.log` | Scale 0.05, scale 0.1 and the full history: killed, out of memory (exit 137) |
| `generate_s005.log`, `generate_s010.log` | Generating the scale 0.05 and 0.1 copies |
| `baseline_duckdb_full.log` | DuckDB, today's volume, 2 GB: finishes in 5 min 1 s |
| `baseline_duckdb_triple.log` | DuckDB, triple volume, 2 GB: out of memory |
| `baseline_duckdb_triple_6gb.log` | DuckDB, triple volume, 6 GB, first try (18 Dec): no result, because the laptop's disk filled |
| `baseline_duckdb_triple_6gb_capped.log` | DuckDB, triple volume, 6 GB, temporary files capped at 6 GB (20 Dec): out of memory after 6 min 42 s, 5.6 GB already on disk |

## Data, layout, corrections and the mid-lab change

| Log | What it shows |
|---|---|
| `explore_full.log` | The checks behind `docs/data_findings.md`, on the full history |
| `layout_tests.log` | File count, file size, compression and partitioning tests (runtime report, "File layout") |
| `correction_effect.log`, `correction_effect_v5.log` | Per promotion, before and after Finance's corrections, by time travel |
| `evolve_tables.log`, `evolve_tables_v5.log` | The mid-lab change. The v5 run's 71 min include a laptop sleep from 12:26 to 13:33 (runbook, "Note: power"). |
| `promo_after_evolve.log` | The promotion report and table settings after the change |

## Table maintenance

| Log | What it shows |
|---|---|
| `maintain_tables_crash_diskfull.log` | Stopped when the disk was full |
| `maintain_tables_orphan_limit_error.log` | Iceberg refusing an orphan clean-up younger than 24 hours. The job was fixed after this. |
| `maintain_tables.log`, `maintain_tables_v5.log` | Compaction, snapshot expiry and orphan clean-up, with the effect of each |
| `maintain_tables_after_drills.log` | 20 December, after the drills and the layout test: deleted drill 1's 6 leftover files. 16 min 18 s, with lab 5B busy alongside (up to 2.6 cores). |

## Practice drills (`docs/postmortems/`)

| Log | What it shows |
|---|---|
| `drill1_killed_mid_write.log`, `drill1_reprocess_output.log` | Drill 1: the month job killed mid-write, and the table's state before and after |
| `drill1_recovery_reprocess.log`, `drill1_recovery_compare.log` | Drill 1 recovery: the month rerun, then 0 extra and 0 missing rows |
| `drill1_find_leftovers.log` | The files the killed run left behind |
| `drill1_leftovers_before_cleanup.log`, `drill1_leftovers_after_cleanup.log` | The same 6 files still there on 20 December (53 hours old), and none left after maintenance |
| `drill2_changed_column.log`, `drill2_run_output.log` | Drill 2: an export with a changed column type, stopped by the guard before any write |
