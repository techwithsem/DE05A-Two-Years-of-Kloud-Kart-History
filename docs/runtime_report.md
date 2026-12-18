# Runtime report: what the pipeline costs, measured

Every number here comes from a timed run on the lab machine, never an estimate. The logs
are in `work/logs/`, named in each section.

- **Lab machine:** Spark in one container, pinned to 4 CPUs and 6 GB with no swap. The
  "laptop" baseline container is pinned to 2 CPUs and 2 GB with no swap.
- **Data:** the full history is 2.16 GB in 9,255 files: 107.9 million raw events and
  5.3 million raw order lines over two years.

## The targets

| Target | Measured | Held? |
|---|---|---|
| Full rebuild in under 20 minutes | **21 min 56 s** end to end (run 4); the pipeline's own timer says 21 min 32 s | **No, missed by about 2 minutes** |
| One month in under 3 minutes: December 2024 | **2 min 54 s** end to end (pipeline 161 s) | Yes |
| One month in under 3 minutes: November 2025 | **3 min 7 s** end to end (pipeline 172 s) | **No, by 7 s** end to end; yes by the pipeline's timer |

The reprocessed November 2025 matches the full rebuild exactly: 0 extra and 0 missing rows
in `events`, `order_lines` and `hourly_activity` (`compare_2025-11.log`). Every run's row
counts balanced (`row_counts`, all `balanced = true`).

**Why the rebuild misses.** Events take 1,022 s of the 1,292 s (79%). They are built one
month at a time, about 40 s per month for 25 months (`run4_full_final.log`):

| Step | Run 4 |
|---|---:|
| Check exports | 7.9 s |
| Reference tables | 12.5 s |
| Events, 25 months | 1,022.0 s |
| Order lines | 67.3 s |
| Corrections | 25.8 s |
| Promotion report | 78.3 s |
| Row counts (re-reads every raw file) | 74.6 s |
| **Total** | **1,292.2 s** |

A month's fixed cost is small: the nearly empty month of October 2026 (470 events) takes
2.4 s. The 40 s is real work: reading, checking, finding resent copies and writing. A
single pass over all months was tried and rejected because it filled the disk (ADR 0004).
Closing the gap needs about 9 s less per month, so the next step is to test one setting at
a time on a single month (3 minutes per test) before paying for another 22-minute rebuild.

## Adwoa's pandas script: where and why it fails

Her script (`analyst_promo_report.py`, unchanged) run in the 2 CPU / 2 GB container.
Peak memory is sampled every second with `docker stats` (`baseline_summary.log`).

| Data | Size | Time | Peak memory | Result |
|---|---|---:|---:|---|
| Scale 0.02 (dev copy) | 113 MB | 84 s | 1,455 MiB | Finishes |
| Scale 0.1 | about 220 MB | 72 s | 1,890 MiB | **Killed: out of memory (exit 137)** |
| Full history | 2.1 GB | 59 s | 1,985 MiB | **Killed: out of memory (exit 137)** |

- **Where it fails:** while loading the clickstream. Both failed runs stop right after
  "reading 9,203 files" (`baseline_pandas_s010.log`, `baseline_pandas_full.log`), before
  any calculation.
- **Why:** the script reads every event file into one table in memory. At scale 0.02 that
  table already uses 71% of the 2 GB. Five times the data cannot fit.
- **Largest size it survives:** 0.02 of today's volume. It fails at 0.1, so its limit lies
  between 2% and 10% of today's data. Scales 0.25 and 0.5 were not run, since 0.1 already fails.

## The same job on one machine, in DuckDB

`work/baseline/duckdb_promo_report.py` does the same cleaning and builds the same
74-promotion report, in the same 2 CPU / 2 GB container (`baseline_duckdb_full.log`).

| Data | Time | Peak memory | Result |
|---|---:|---:|---|
| Full history | 301 s (5 min 1 s) | 1,610 MiB (`docker stats`); 2,048 MB counting the file cache | Finishes, 74 promotions |

Almost all of it (287 s) is turning 108 million events into hourly counts. DuckDB streams
the files instead of holding them all in memory, so it finishes on the laptop where pandas
cannot.

This is not the same work as the Spark rebuild. DuckDB builds only the report. Spark also
writes every clean table, the rejected rows with their reasons, the corrections audit and
the row count check, in Iceberg tables that support time travel and one-month reprocessing.

## The pipeline in Spark, with Spark UI evidence

Run 4 is application `local-1797510205305` in the Spark history server
(`docker compose --profile history up -d spark-history`, then port 18080). Its stage
summary is saved in `docs/evidence/run4_full_final_stages.json`:

- 335 stages, 1,304 s
- 1,508 MB shuffled in total, **0 MB spilled** to disk
- The slowest stages are short tasks waiting on each other, not one overloaded task. The
  longest stage took 62.5 s, but its slowest task took only 1.1 s, with a median of 0.7 s.

## Tuning steps

Runs 1 and 2 stopped during March 2025 when the Spark driver lost its connection; the log
does not record why. So the fair comparison is the first six months of events
(September 2024 to February 2025), which every run finished. The settings are read from
each run's Spark event log.

| Run | What changed | First 6 months of events | Full rebuild |
|---|---|---:|---:|
| 1 | 64 shuffle partitions, AQE on, broadcast up to 32 MB | 444.9 s | stopped |
| 2 | + 16 MB read splits, zstd for shuffle files | 410.7 s (−8%) | stopped |
| 3 | + uncompressed in-memory cache, `none` write distribution for events, hashed duplicate check (ADR 0004) | 201.9 s (−51%) | 25 min 52 s |
| 4 | + at most 16 tasks per month (`coalesce(16)`) | 213.2 s | **21 min 56 s** |

- **Run 2 to run 3 changed several things at once,** so their separate effects are not
  known. ADR 0004 measures the biggest one: with `hash` distribution, each month was
  written by 1 task while 3 cores sat idle.
- **Run 3 to run 4** targets the small-file months (July to October 2025, 96 files a day).
  June to September 2025 fell from 279.2 s to 156.5 s, about half of the 3 min 56 s
  saved overall.

## File layout

The same 120 days of events were written six ways. Then Adwoa's main question ran on each:
views, cart adds and purchases by day and category for the last 90 days (`layout_tests.log`).

| Layout | Files | Average file | Write | Question | Files read | MB read |
|---|---:|---:|---:|---:|---:|---:|
| Many small files (zstd) | 400 | 1.1 MB | 133.6 s | 6.6 s | 400 | 439 |
| Large files, zstd | 2 | 213.1 MB | 90.7 s | 4.0 s | 2 | 426 |
| Large files, snappy | 2 | 296.1 MB | 93.5 s | 4.1 s | 2 | 592 |
| Large files, gzip | 2 | 202.4 MB | 125.6 s | 4.4 s | 2 | 405 |
| Partitioned by month, zstd | 5 | 82.7 MB | 121.2 s | **2.9 s** | 4 | 321 |
| Partitioned by day, zstd | 121 | 2.9 MB | 180.0 s | 4.8 s | 91 | **263** |

- **Small files cost time:** 400 small files take 65% longer to query than 2 large ones
  holding the same rows.
- **Compression:** zstd writes fastest. Its files are 28% smaller than snappy's and only 5%
  larger than gzip's, and gzip takes 38% longer to write. The tables use zstd.
- **Partitioning:** daily partitions read the fewest bytes (263 MB) because they skip 30
  whole days. They are still slower than monthly ones: at this volume a day is only about
  3 MB, so the time goes into opening 91 small files. Monthly partitions answer fastest.

## Table maintenance

`maintain_tables.py` runs compaction, then version expiry (keeping the newest 5), then
orphan file clean-up, on every table (`maintain_tables.log`).

| Table | Files before → after | Versions before → after |
|---|---|---|
| events | 265 → 795 | 28 → 5 |
| order_lines | 54 → 791 | 6 → 6 |
| rejected_rows | 3 → 3 | 34 → 5 |
| products, promotions, hourly_activity | unchanged | unchanged |

- **Version expiry worked:** 28 → 5 versions for `events`, 34 → 5 for `rejected_rows`.
- **Compaction made the file count worse.** The mid-lab change moved `events` and
  `order_lines` to daily partitions, while the old files stayed monthly. Compaction
  rewrites every file into the table's current layout, so two years of monthly files
  became about 790 daily ones. `order_lines` files fell to 0.1 MB on average. The rows are
  unchanged and still balance; only reads get slower, as the layout tests predict.
- **Orphan clean-up** only deletes files older than 24 hours, Iceberg's own lower limit.
  An earlier version of the job asked for 60 minutes, and Iceberg refused it
  (`maintain_tables_orphan_limit_error.log`).
- **The disk is the real limit.** The first maintenance run filled the machine's disk and
  crashed (`maintain_tables_crash_diskfull.log`). The finished run used 2 GB of driver
  memory instead of 4 GB.

## Triple volume

Not measured. A triple-volume run (reading the history three times) writes three times the
tables and temporary files, and the lab machine had about 5 GB of disk free. So whether one machine still meets
the targets at three times today's volume is not proven. The single-pass attempt (ADR 0004)
already showed that the disk, not the CPUs, runs out first.
