# ADR-002: Daily partitions for Adwoa's last 90 days

## Context

The mid-lab change: Adwoa now mostly asks about **the last 90 days, by day and by
category**. `events` and `order_lines` were partitioned by month. The change had to be
made on the existing tables, without rebuilding two years of history.

Six layouts of the same 120 days of events were tested on her question: views, cart adds
and purchases by day and category for the last 90 days (`work/logs/layout_tests.log`).

| Layout | Files | Average file | Question | MB read | Files skipped |
|---|---:|---:|---:|---:|---:|
| Monthly partitions | 5 | 82.7 MB | **2.9 s** | 321 | 1 |
| Daily partitions | 121 | 2.9 MB | 4.8 s | **263** | 30 |
| No partitions, 2 large files | 2 | 213.1 MB | 4.0 s | 426 | 0 |
| No partitions, 400 small files | 400 | 1.1 MB | 6.6 s | 439 | 0 |

Daily partitions read the fewest bytes, because whole days outside the 90 are skipped.
At today's volume they are still slower than monthly ones: a day of events is only about
3 MB, so the time goes into opening many small files.

## Decision

1. **Add a daily partition field** to `events` and `order_lines`
   (`REPLACE PARTITION FIELD ... WITH days(...)`, in `evolve_tables.py`). This is
   Iceberg partition evolution: only the table description changes. No data file is
   rewritten, old files keep their monthly layout, and queries read both layouts
   together.
2. **Write each day as one file, sorted by category, then time**
   (`WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY category, event_ts`). Rows of one
   category sit together in each file, so a filter on category can skip blocks of rows
   by their minimum and maximum values. The first version sorted across the whole month
   (`WRITE ORDERED BY`): the same order inside each file, but it needs a sampling pass
   first and split some days over two files. Writing by day was about 10 s a month
   faster (four alternating runs on 20 December, `docs/runtime_report.md`).
3. **Only the recent months stay daily.** Maintenance merges the files of the months
   that hold the last 90 days into the daily layout. It merges everything older back
   into the original monthly layout (Iceberg's `output-spec-id` option, in
   `maintain_tables.py`).

## Alternatives rejected

- **Keep monthly partitions only.** It answered fastest in the test (2.9 s against
  4.8 s). It was rejected because the gap is a small-file cost that shrinks as days grow
  larger, while the bytes saved grow with volume. At three times today's volume a day of
  events is about 9 MB. Monthly partitions also could not replace a single day: lab 5B
  will add data day by day, and a daily partition lets one day be rewritten on its own.
- **Rewrite all history into daily partitions.** The brief rules out rebuilding
  history, and it would make about 760 days of 3 MB files for no benefit: the old
  history is read by month, never by day.
- **Partition by category as well.** There are only 4 categories, and day by category
  would split each 3 MB day into four files of under 1 MB. Sorting by category gives most of the
  skipping without more files.
- **Let compaction use the newest layout everywhere** (Iceberg's default). Measured on
  18 December: it rewrote `events` from 265 files into 795, and `order_lines` from 54
  into 791 files of 0.1 MB on average. That is the small-file problem this decision is
  meant to avoid.

## Consequences

- **Old and new layouts live side by side.** Iceberg plans each file with the layout it
  was written in, so Adwoa's queries need no change.
- **Every write now sorts.** The category sort adds a shuffle to each write. Measured
  effect on a one-month reprocess: see `docs/runtime_report.md`, "One month after the
  mid-lab change".
- **Reprocessing an old month writes daily files** until the next maintenance run
  merges them back into the monthly layout.
- **Daily `order_lines` files are tiny** (a day holds about 6,700 lines). Only the
  recent months stay daily, so this stays at about 120 small files.
- **What would change the decision:** if Adwoa's queries moved back to whole months, or
  a day of events stayed under a few MB at higher volumes, monthly partitions would be
  simpler and faster.
