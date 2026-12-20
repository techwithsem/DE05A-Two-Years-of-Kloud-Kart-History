# Runtime report: what the pipeline costs, measured

Every number here comes from a timed run on the lab machine, never an estimate. The logs
are in `work/logs/`, named in each section.

- **Lab machine:** one laptop (15.8 GB of memory, 6 cores). Spark runs in one container,
  pinned to 4 CPUs and 6 GB with no swap. The "laptop" baseline container is pinned to
  2 CPUs and 2 GB with no swap.
- **Data:** the full history is 2.16 GB in 9,255 files: 107.9 million raw events and
  5.3 million raw order lines over two years.
- **Conditions matter on a laptop.** On 18 December the battery ran low, and Windows was
  short of memory and paging the Docker VM. Runs made then are marked; run 6 was made on
  the charger with 4.3 GB of memory free.

## The targets

| Target | Best measured | Held? |
|---|---|---|
| Full rebuild in under 20 minutes | **21 min 56 s** (run 4); **22 min 50 s** in fair conditions on 18 December (run 6) | **No, missed by 2 to 3 minutes** |
| One month in under 3 minutes, before the mid-lab change | **2 min 54 s** (December 2024); 3 min 7 s (November 2025) | Yes for December 2024; November 2025 by 7 s |
| One month in under 3 minutes, after the mid-lab change | 4 min 26 s (November 2025, 18 Dec); 4 min 37 s with writes grouped by day (20 Dec, lab 5B running alongside) | **No** (see below) |
| Reprocessed month matches a full rebuild | 0 extra and 0 missing rows, every time it was checked (4 checks) | Yes |

Every full run's row counts balanced (51 of 51 lines `balanced = true`).

### Why the full rebuild misses

Events take three quarters of the time. They are built in passes over the raw folders.

| Step | Run 4 (17 Dec) | Run 5 (18 Dec, low battery, paging) | Run 6 (18 Dec, fair) |
|---|---:|---:|---:|
| Check exports | 7.9 s | 14.1 s | 4.8 s |
| Reference tables | 12.5 s | 11.8 s | 13.1 s |
| Events | 1,022.0 s (25 one-month passes) | 1,190.7 s (13 two-month passes) | 1,020.4 s (13 two-month passes) |
| Order lines | 67.3 s | 79.2 s | 73.2 s |
| Corrections | 25.8 s | 30.8 s | 26.0 s |
| Promotion report | 78.3 s | 108.0 s | 137.1 s |
| Row counts (re-reads every raw file) | 74.6 s | 77.4 s | 77.4 s |
| **Pipeline total** | **1,292.2 s** | **1,515.2 s** | **1,355.1 s** |
| **End to end, with Spark start-up** | **21 min 56 s** | **25 min 41 s** | **22 min 50 s** |

- **Where the events time goes,** timed part by part on three months
  (`month_parts` benchmark): reading and checking the month into memory 17 to 24 s,
  finding repeated ids 5 to 8 s, writing 16 to 23 s. Garbage collection was 4.9% of task
  time in run 4, and nothing spilled to disk. Over the whole run the 4 cores were 82%
  busy (task run time against 4 × the run's length), so the time is real work, not
  waiting.
- **Tried and rejected: not keeping the month in memory.** It was slower or equal in all
  three months (54.5 against 50.8 s, 58.0 against 44.3 s, 42.6 against 43.3 s).
- **Tried and kept: two months per pass.** A month reads its own folders plus the next
  ones for late events, so an old-storefront month reads 6.6 million rows to keep 3.3
  million. Two months per pass reads those late folders once. Back to back on the same
  session, a pass of two months took 77.1 s against 106.7 s for the two months apart, and
  91.3 s against 111.3 s. **End to end it made no difference:** 1,020 s of events in run 6
  against 1,022 s in run 4. It is kept because it reads fewer rows and was never slower.
- **The machine itself varies by more than the gap.** The promotion report, unchanged
  code, took 78 s, 108 s and 137 s in three runs. A 2 to 3 minute miss is within what the
  same laptop does on different hours.

**What would close the gap,** next in line: build the hourly event counts while each
pass's rows are already in memory, instead of reading all 108 million events back for the
promotion report (78 to 137 s); and run with a machine that is not also running Windows
applications.

### One month after the mid-lab change

The mid-lab change (ADR-002) first added `WRITE ORDERED BY category, event_ts`. Iceberg
then uses range distribution: it first samples the whole month to find split points,
then moves every row. The events step of a month went from 54 to 61 s to 92 to 100 s:

| Run | Events step | Month, pipeline | End to end |
|---|---:|---:|---:|
| Before the change (18 Dec) | 61.2 s | 194.8 s | 3 min 47 s |
| After the change, range distribution | 100.0 s | 239.5 s | 4 min 26 s |

**Then tested: writes grouped by day.** With `hash` distribution, each day goes whole to
one writer task and is sorted there by category and time, with no sampling pass. The rows
inside each file are in the same order as before. November 2025, four runs on 20 December,
alternating so that a warm disk cache or a busy moment could not favour one layout:

| Run (20 Dec) | Layout | Events step | Order lines | Month, pipeline | End to end | Lab 5B at most |
|---|---|---:|---:|---:|---:|---:|
| 1 | range | 114.7 s | 43.6 s | 275.7 s | 4 min 57 s | 1.5 cores |
| 2 | by day | 107.3 s | 32.0 s | 255.9 s | 4 min 37 s | 0.3 cores |
| 3 | range | 100.6 s | 44.2 s | 282.9 s | 5 min 3 s | 0.6 cores |
| 4 | by day | 105.2 s | 36.1 s | 264.8 s | 4 min 45 s | 0.6 cores |

- **Grouped by day was faster in both pairs, by 18 to 20 s a month, but only about 10 s
  of that is the layout.** Writing the order lines took 32 to 36 s against 44 s. The
  events step was the same within the noise (105 to 107 s against 101 to 115 s). The
  rest of the gap is in steps the layout does not touch: run 3's row count took 15 s
  longer than the other three.
- **It writes one file per day:** 30 events files and 30 order-line files for November,
  against 34 and 33 with range, for the same bytes (`month_2025-11_layout_files.log`).
- **The month still matched the full rebuild:** 0 extra and 0 missing rows in all three
  tables (`compare_2025-11_hash_by_day.log`).
- All four runs are slower than those of 18 December because lab 5B was running on the
  same laptop.

So the pipeline now groups writes by day: `WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED
BY category, event_ts` in `evolve_tables.py`, put on the existing tables with that same code
on 20 December (`layout_by_day_applied.log`). The gain is small, about 10 s a month and
one file per day instead of a few split days, and nothing measured got slower. It does
not reach the 3-minute target.

## Adwoa's pandas script: where and why it fails

Her script (`analyst_promo_report.py`, unchanged) run in the 2 CPU / 2 GB container.
Peak memory is sampled every second with `docker stats` (`baseline_summary.log`).

| Data | Size | Time | Peak memory | Result |
|---|---|---:|---:|---|
| Scale 0.02 (dev copy) | 113 MB | 84 s | 1,455 MiB | Finishes |
| Scale 0.05 | 170 MB | 70 s | 1,904 MiB | **Killed: out of memory (exit 137)** |
| Scale 0.1 | about 220 MB | 72 s | 1,890 MiB | **Killed: out of memory (exit 137)** |
| Full history | 2.1 GB | 59 s | 1,985 MiB | **Killed: out of memory (exit 137)** |

- **Where it fails:** while loading the clickstream, right after "reading 9,203 files",
  before any calculation (`baseline_pandas_*.log`).
- **Why:** it reads every event file into one table in memory. At scale 0.02 that table
  already uses 71% of the 2 GB.
- **Largest size it survives: 2% of today's volume.** It fails at 5%.

## The same job on one machine, in DuckDB

`work/baseline/duckdb_promo_report.py` does the same cleaning and builds the same
74-promotion report.

| Data | Machine | Time | Peak memory | Result |
|---|---|---:|---:|---|
| Today | 2 CPUs, 2 GB | 301 s (5 min 1 s) | 1,610 MiB | Finishes, 74 promotions |
| 3 × today | 2 CPUs, 2 GB | stopped after about 6 min | 1.3 GiB, its whole limit | **Out of memory** while removing duplicate events |
| 3 × today | 4 CPUs, 6 GB (Spark's budget) | stopped after 6 min 42 s | 4,970 MiB, its 4.5 GB limit full | **Out of memory** while removing duplicate events, after writing 5.6 GB to disk (see triple volume) |

DuckDB streams the files, so it finishes today's volume on the laptop where pandas
cannot. At triple volume, the duplicate check has to remember 324 million event ids at
once, and neither 2 GB nor Spark's 6 GB is enough.

This is not the same work as the Spark rebuild. DuckDB builds only the report. Spark also
writes every clean table, the rejected rows with their reasons, the corrections audit and
the row count check, in Iceberg tables with time travel and one-month reprocessing.

## The pipeline in Spark, with Spark UI evidence

Run 4 is application `local-1797510205305` in the Spark history server
(`docker compose --profile history up -d spark-history`, then port 18080). Its stage
summary is saved in `docs/evidence/run4_full_final_stages.json`, and pictures of its
Spark UI pages are next to it:

- 335 stages, 1,304 s
- 1,508 MB shuffled in total, **0 MB spilled** to disk
- **No stage is held up by one overloaded task.** The longest stage in the Spark UI's list
  (`run4_stages_longest_first.png`), stage 376 at 56 s, has 8 tasks of 4 to 9 s, median
  8 s (`run4_busiest_stage_task_times.png`). Its last 4 tasks started 48 s after the first
  4, because stage 377 held the other cores at the same time. The stage that took longest
  from submission to end, 435 at 62.5 s, mostly waited for cores the same way: its 13
  tasks ran 0.4 to 1 s each (`run4_longest_stage_task_times.png`).
- **Run 7** (triple volume, application `local-1797605857485`): the stage that spilled
  the most, in the order lines step, wrote 267 MiB to disk spread evenly over its tasks,
  66.8 MiB on each of 4 (`run7_triple_volume_spill_stage.png`).

## Triple volume

**Method:** the history read three times, with each extra copy given its own event and
order ids (`--copies 3`), so the copies count as new data rather than being removed as
duplicates. Spark wrote to a separate namespace (`KK_NAMESPACE=lake.kk3x`).

| Tool | Machine | Time | Result |
|---|---|---:|---|
| DuckDB | 2 CPUs, 2 GB | about 6 min | **Out of memory** |
| DuckDB | 4 CPUs, 6 GB | 6 min 42 s, then stopped | **Out of memory**, after writing 5.6 GB to disk |
| Spark pipeline, full rebuild | 4 CPUs, 6 GB | **75 min 47 s** | **Finishes, every row count balanced** |

The Spark rebuild at triple volume took 3.3 times as long as at today's volume (22 min 50 s),
so on this machine its time grows in step with the data. The events took 58 min 26 s (17 min
at today's volume), order lines 4 min 30 s, corrections 2 min 15 s, and the report 6 min 5 s.
It is the first run that ran short of memory. 573 MB spilled to disk (0 MB at today's
volume): about 150 MB in the events passes, 280 MB writing the order lines and 169 MB in
the report step. And from the November to December 2024 pass on, a pass's events no
longer all fit in the in-memory cache (104 "not enough space to cache" warnings between
15:03 and 15:26, where the printed log stops). That pass, the busiest, took 419 s against
144 to 245 s for the other passes the log shows. It slowed down but did not fail. Evidence: `run7_triple_volume_summary.log` and
`run7_triple_volume_show_runs.log`. The job's own printed output stops at 15:27, because a
commit at that time let the pre-commit hooks rewrite the log file while the job still had it
open. The times above come from the Spark event log and the tables' version history instead.

**DuckDB with Spark's budget runs out of memory too.** With a 4.5 GB memory limit,
4 threads and at most 6 GB of temporary files (`--spill-limit 6GB`), it stopped after
6 min 42 s while removing duplicate events: "could not allocate block of size 256.0 KiB
(4.1 GiB/4.1 GiB used)". By then it had written 5.6 GB of temporary files, below the
6 GB cap, and the container's memory had peaked at 4,970 MiB
(`baseline_duckdb_triple_6gb_capped.log`, 20 December). Lab 5B was running on the same
laptop at the time, using up to 2.6 cores. That slows the run but does not change where
the memory ran out.

A first try on 18 December gave no result at all. With no cap, DuckDB's temporary files
grew Docker's disk image (43.8 GB) until C: had 1.5 GB left, and the run died after
3 min 53 s with a bus error (`baseline_duckdb_triple_6gb.log`); after that Docker could not
write at all. Hence the cap, and the runbook's rule: keep 10 GB free on C:.

**Not tried:** a DuckDB version that, like the Spark job, removes duplicates a month or
two at a time. It would need far less memory, and it is the test to run before ruling out
one machine without Spark at this volume.

## Tuning steps

Runs 1 and 2 stopped during March 2025 when the Spark driver lost its connection; the log
does not record why. So the fair comparison is the first six months of events (September
2024 to February 2025), which every run finished. Settings are read from each run's Spark
event log.

| Run | What changed | First 6 months of events | Full rebuild |
|---|---|---:|---:|
| 1 | 64 shuffle partitions, AQE on, broadcast up to 32 MB | 444.9 s | stopped |
| 2 | + 16 MB read splits, zstd for shuffle files | 410.7 s (−8%) | stopped |
| 3 | + uncompressed in-memory cache, `none` write distribution for events, hashed duplicate check (ADR-004) | 201.9 s (−51%) | 25 min 52 s |
| 4 | + at most 16 tasks per month (`coalesce(16)`) | 213.2 s | **21 min 56 s** |
| 6 | + two months per pass | 206.7 s | 22 min 50 s |

- **Run 2 to run 3 changed several things at once,** so their separate effects are not
  known. ADR-004 measures the biggest one: with `hash` distribution, each month was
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
  3 MB, so the time goes into opening 91 small files. ADR-002 explains the choice.

## Table maintenance

`maintain_tables.py` runs compaction, then version expiry (keeping the newest 5), then
removal of unused files, and prints what each step did.

**First version (`maintain_tables.log`, before the fix).** Compaction wrote everything into
the newest layout, daily, so it made the small-file problem worse: `events` went from 265
to 795 files, and `order_lines` from 54 to 791 files of 0.1 MB on average.

**Fixed version (`maintain_tables_v5.log`).** The months holding the last 90 days are
merged into daily files; older history is merged back into the monthly layout.

| Table | Compaction | Files before → after | Versions before → after |
|---|---|---|---|
| events | recent: 59 files into 156 daily ones; older: 342 files into 52 monthly ones | 435 (3.9 MB average) → **242 (6.0 MB)** | 16 → 5 |
| order_lines | older: 19 files rewritten | 86 → 86 | 8 → 7 |
| rejected_rows | nothing to merge | 3 → 3 | 24 → 5 (2 data files freed) |
| products, promotions, hourly_activity | nothing to merge | unchanged | 4 to 5, already within the limit |

- **Named versions are kept on purpose.** `order_lines` keeps 7 versions because the
  `before_corrections`, `after_corrections` and `full_build` tags hold theirs; that is
  what makes the corrections auditable by time travel. The same tags keep the files that
  compaction replaced, so their disk space comes back only when the tags move to a newer
  version.
- **Unused files:** none were old enough to delete. Iceberg deletes only files older than
  24 hours. An earlier version of the job asked for 60 minutes, and Iceberg refused
  (`maintain_tables_orphan_limit_error.log`). The 6 files left by the first practice drill
  (6.1 MB, `find_leftovers.py`) were deleted by the run on 20 December, after which no
  table had any left (`maintain_tables_after_drills.log`, `drill1_leftovers_*.log`). That
  run took 16 min 18 s, with lab 5B busy on the same laptop (up to 2.6 cores).
- **The disk is the real limit.** The first maintenance run filled the laptop's disk and
  crashed (`maintain_tables_crash_diskfull.log`). The runbook now asks for 10 GB free.
