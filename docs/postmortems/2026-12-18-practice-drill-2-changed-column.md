# Post-mortem: a new export with one column changed (practice drill)

- **Date:** 18 December 2026
- **Kind:** practice drill, run by the student before the instructor's unannounced drills
- **Evidence:** `work/logs/drill2_changed_column.log`, `work/logs/drill2_run_output.log`

## Summary

A new order export was dropped beside the history with `discount_ghs` written as text
instead of a number. The next run stopped 5 seconds after it started, before opening any
table. Its message named the file, the column, and the type it found and expected. No
table changed, so no wrong number was ever written.

## Timeline (18 December, laptop time)

| Time | What happened |
|---|---|
| 14:14 | A copy of the October 2026 order export (256,672 lines) was dropped as `orders/export_date=2026-10-09/`, with `discount_ghs` as text. |
| 14:14:45 | First run (`reprocess_month.py --month 2026-09`). It stopped at the export check. The message also named an extra `export_date` column: the copy had picked up its folder name as a column when it was made. |
| 14:15:20 | The file was made again with only `discount_ghs` changed, and the same run started again (run `d0e228d55510`). |
| 14:15:28 | Stopped with exit code 1: `column discount_ghs is string, expected decimal128(12, 2). stopping so no wrong numbers are written.` |
| 14:15:30 | No table metadata mentions run `d0e228d55510`: nothing was written. The drill export was removed. |

## Effect on Nana's numbers

None. If the file had been read, text discounts would have failed to convert or become
empty. October's revenue after discount would then have been overstated by every discount
in that export. Because the run stopped before reading any rows, that never happened.

## How it was found

By the export check, which runs first in every full rebuild and month reprocess
(`kloudkart/guard.py`, the improvement in `docs/improvement.md`). It reads the column
list of every export file, without reading the rows, and compares names and types with
the schema. It also caught the accidental
extra column in the first attempt.

## What the runbook got right

- **Section 2** sent the reader straight to section 2a from the message's last words
  ("stopping so no wrong numbers are written").
- **Section 2a** says the tables are untouched, says not to edit or delete the raw export,
  and says to ask the sender whether the change is intended. All three held.

## What the runbook got wrong or left out

- **It did not say what the check cannot see.** The check compares names and types only.
  A change of meaning that keeps the type passes it. An example is a discount sent in
  pesewas but still stored as a decimal number. That export would load and silently
  inflate the discounts 100 times.

## Contributing factors

- Two order systems already wrote different shapes once (the platform switch). A third
  change is likely when either system is upgraded.
- Parquet files carry their own column types, so a type change reaches the pipeline
  without any warning from the sender.

## Actions taken

1. **Updated runbook section 2a** to say the check covers names and types only, and to
   compare a new-format month's revenue with the month before.
2. **Kept the drill's evidence**: the run's output and the exact message are in
   `work/logs/`.
3. **Not done, proposed:** a value check (for example, flag a month whose average discount
   per line moves by more than 50% from the month before). It would catch a change of
   meaning that keeps the type.
