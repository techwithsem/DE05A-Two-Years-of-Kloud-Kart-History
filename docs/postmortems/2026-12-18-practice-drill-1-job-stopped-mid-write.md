# Post-mortem: a month reprocess stopped part way through its write (practice drill)

- **Date:** 18 December 2026
- **Kind:** practice drill, run by the student before the instructor's unannounced drills.
  The stop was deliberate: `kill -9` on the job, the closest thing to a crash or a pulled
  plug.
- **Evidence:** `work/logs/drill1_killed_mid_write.log`, `drill1_reprocess_output.log`,
  `drill1_recovery_reprocess.log`, `drill1_recovery_compare.log`, `drill1_find_leftovers.log`,
  and for the clean-up on 20 December `drill1_leftovers_before_cleanup.log`,
  `maintain_tables_after_drills.log`, `drill1_leftovers_after_cleanup.log`

## Summary

A one-month reprocess of February 2026 was killed while it was writing events. The table
never moved to a half-written version: readers stayed on the last complete one. Running
the same command again restored the month, and it matched the last full rebuild row for
row. The killed run left 6 unused data files (6.1 MB), which can only be deleted after
24 hours. Table maintenance deleted them on 20 December.

## Timeline (18 December, laptop time)

| Time | What happened |
|---|---|
| 14:02:28 | `reprocess_month.py --month 2026-02` started (run `2d6117ccfa2a`). `events` was on metadata version `v22`. |
| 14:03 | The export check (14.4 s) and reference tables (14.6 s) finished. The events step began. |
| 14:05:32 | The run had written its first data files for February. The job was killed (`kill -9`). |
| 14:05:35 | No job processes left. `events` was still on `v22`. 6 new data files sat in its folder. |
| 14:06 | Runbook section 1: `show_runs.py`. Run `2d6117ccfa2a` was on no table version and not in "runs that finished". |
| 14:06:25 | Runbook section 2, step 3: the same command run again (run time 4 min 43 s). |
| 14:11 | The month's row counts balanced. `compare_month.py --month 2026-02`: 0 extra and 0 missing rows in all three tables. |
| 14:16 | The new `find_leftovers.py` listed the 6 unused files (6.1 MB). They can be cleaned up from 14:05 on 19 December. |

## Effect on Nana's numbers

None. Every reader saw the last complete version of `events` the whole time. That version
held the same February rows as the rebuilt one, so no figure changed at any point.
February 2026 is the month with the 429,495 resent events, so a half-loaded February
would have shown wrong views and purchases. It was never visible.

## How it was found

The job's output stopped after "reference tables", with no error message: a killed
process cannot print one. `show_runs.py` confirmed the run never finished, because its
run id was missing from the "runs that finished" list.

## What the runbook got right

- **"A table changes all at once or not at all."** The table history proved it: the
  newest `events` version was the same before and after the kill.
- **"Run the same command again"** was safe and enough. The reprocess replaces whole
  months, so nothing was doubled.
- **`compare_month.py`** proved the recovered month correct, not just present.
- **The 24-hour rule** for deleting unused files held. Iceberg itself refuses anything
  younger.

## What the runbook got wrong or left out

- **No way to see the leftovers before the 24 hours were up.** The runbook said to remove
  them later, but gave no way to check now that a recovery was clean. Counting them took
  an improvised script.
- **It assumed every failure prints an error.** Step 2 said "read the error at the end of
  the job's output". A killed job leaves none.

## Contributing factors

- An Iceberg write puts its data files on disk first and records them in a new table
  version only at the end. A stop between the two leaves files that no version lists.
  That is what keeps readers safe, and it is also why files are left behind.
- The lake is a plain folder catalog on one disk. Nothing else tracks in-progress writes,
  so the leftovers are only found by comparing the folder with the table's file list.

## Actions taken

1. **Built `work/jobs/find_leftovers.py`.** It lists, per table, the data files no version
   uses, their size, and when they become cleanable. It found exactly the 6 files.
2. **Updated the runbook** (`docs/runbooks/recovery.md`):
   - section 2, step 2 now covers a job that stops with no error;
   - section 2, step 5 now lists the leftovers before removing them.
3. **Cleaned up on 20 December.** `find_leftovers.py` still listed the 6 files, by then
   53 hours old and so cleanable. `maintain_tables.py` deleted them ("deleted 6 unused
   files older than 24 hours" for `events`), and `find_leftovers.py` then found none in
   any table.
