# ADR-004: Handling uneven work across tasks (skew)


## Context

Spark splits each step into tasks, one per core: 4 cores here. A step lasts as long as its
slowest task. If one task gets most of the work, the other cores sit idle. The brief
names two likely causes:

- **one product** that is far more popular than the rest
- **the Black Friday days**, which are much busier than other days

Measuring the first full-history runs showed two more causes, both bigger than the expected ones:

1. **The table write.** The tables started with Iceberg's `hash` write distribution, which
   gathers all rows of one partition (one month) into one task. Events are loaded one month
   at a time, so every month was written by a single task. In run 1, the write stage of
   October 2024 had **1 task of 21 s while 3 cores were idle**. It also needed a second
   shuffle of 214 MB just to do that.
2. **The read.** An old-storefront month lives in two files of about 32 MB, each with two
   row groups (blocks of rows). With the default read split size, Spark gave each file to
   one task: **2 of 9 tasks did all the work** (25 s each, against a median of 3 s).

The popular product and Black Friday:

- **The popular product.** Every join on `product_id` (adding the category to events and
  order lines) joins a small table: the product list has 1,200 rows. Spark copies that
  table to every task (a broadcast join), so rows are never grouped by product, and a
  popular product cannot pile up in one task.
- **Black Friday.** Each month is processed as its own unit, so a busy month only makes
  its own unit longer. In the final full run (run 4), the December months were among the
  slowest: December 2024 (5.0 million events) took 43.7 s and December 2025 (6.8 million)
  took 49.6 s, against a median of 38.2 s for a month. The slowest month was February 2026
  (57.5 s), because it also holds the 429,495 resent copies that are checked and set aside
  (see `docs/runtime_report.md`).

## Decision

1. **Events are written with `write.distribution-mode = none`.** The rows of one write
   already belong to one month, so no regrouping is needed. Each task writes its own
   files, and all 4 cores write.
2. **Read splits of 16 MB** (`spark.sql.files.maxPartitionBytes`), so each row group of
   the raw files is its own task. December 2024 went from 9 tasks (2 busy) to 15 tasks.
3. **Small tables are broadcast** (`spark.sql.autoBroadcastJoinThreshold` = 32 MB, and an
   explicit broadcast hint on the product and repeated-id lists). This keeps the popular
   product from mattering.
4. **Adaptive query execution (AQE) stays on, with skew-join handling.** It is a safety
   net if a join ever has to shuffle. It splits a partition that is much bigger than the
   others.
5. **Duplicate removal no longer groups whole rows by event id.** It counts an 8-byte
   number made from each id (`xxhash64`). Only the few repeated ids are then compared in
   full (see ADR-003). The large shuffle that every row went through is gone.

## Alternatives rejected

- **Salting the product key** (adding a random number to spread one key over several
  tasks). It is the usual fix for a skewed shuffle join. Here the join is broadcast and
  never shuffles, so salting would add code and change nothing.
- **Keeping `hash` distribution and letting AQE split the big partition.** Iceberg asks
  for partitions of about the target file size (128 MB), and a month's events shuffle
  to about 214 MB. So AQE still made one or two tasks, and the second shuffle stayed.
- **Repartitioning by `event_id` before the write.** It spreads the work evenly, but adds
  a full shuffle of every row, the cost we were trying to remove.
- **One pass over all 24 months instead of month by month.** Fewer fixed costs, but the
  first attempt filled the disk with 4.4 GB of temporary shuffle files and stopped Docker.
  Month by month keeps each step's temporary data to a few hundred MB.

## Consequences

- With `none`, each writer task writes its own file, so a month's events land in 11 to 16
  files, not 1 file of about 70 MB. Small files make reads slower. The months with 96
  small raw files a day first split into about 1,000 read tasks and so about 1,000 output
  files (run 3: 703, 1,012, 988 and 326). The pipeline now merges each month's read into
  at most 16 tasks (`coalesce(16)`) before the checks, which caps the files per month at
  16. The `maintain_tables.py` compaction merges them further (measured in
  `docs/runtime_report.md`).
- The mid-lab change (ADR-002) groups event writes by day
  (`WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY category, event_ts`). A month then
  has about 30 day groups to share among the writer tasks, not the single group above,
  and its events step measured no slower than with a sort across the month.
- **If the product list grows past 32 MB,** the join is no longer broadcast and the
  popular product can skew a shuffle join. AQE's skew handling would then split it, at the
  cost of a slower join. The first sign would be one long task in the join stage of the
  Spark UI.
- **If one day ever dominates a month** (a bigger sale than Black Friday), that month's
  unit gets slower, but the work inside it is still spread by row group, not by day.
