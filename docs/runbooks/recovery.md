# Runbook: runs, failures, one month, and going back

For whoever runs the Kloud Kart history pipeline. Every command runs from the project
folder in PowerShell, with the containers up (`docker compose up -d`).

In Git Bash, first run `export MSYS_NO_PATHCONV=1`, or Git Bash rewrites the `/home/...` paths.

Two facts make recovery simple:

- **A table changes all at once or not at all.** Each write adds a new version of the
  table, and readers only move to it once every file of that version is written. A run that
  stops part way leaves the table on its last complete version. Adwoa never sees half a result.
- **Every step replaces whole months.** Running the same step again gives the same
  result, so "run it again" is always safe.

## 1. Did the run finish?

1. A finished run prints the total time on its last line and exits with code 0:

   ```powershell
   docker compose exec spark spark-submit /home/jovyan/work/jobs/build_history.py
   $LASTEXITCODE        # 0 = finished, anything else = it stopped
   ```

2. To check after the fact, list each table's newest versions and the runs that reached the end:

   ```powershell
   docker compose exec spark spark-submit /home/jovyan/work/jobs/show_runs.py
   ```

   - Every write is labelled with its run's id (the `run_id` column). The one exception is
     the correction merge on `order_lines`, which shows an empty `run_id`. It always
     comes straight after its run's order line write, so read it as part of that run.
   - A run writes its row counts only at the very end. A run id that appears on table
     versions but **not** in the "runs that finished" list stopped part way.
   - `all_balanced` must be `true`. If it is `false`, some rows are unaccounted for: treat
     the run as failed, even though it finished.

3. The Spark history server at <http://localhost:18080> lists stopped runs under
   "Show incomplete applications".

## 2. Recover from a failed run

1. **Leave the tables alone.** Readers are still on the last complete version. Do not
   delete files or folders by hand.
2. **Read the error** at the end of the job's output.
   - **No error at all, and the output just stops** means the job was killed from outside
     (for example `kill -9`, or Docker stopping). The exit code is not 0 (137 for a kill)
     and the run is missing from `show_runs.py`'s "runs that finished" list. Go on to step 3.
   - **No new output for many minutes, but the job is still running:** check whether the
     laptop went to sleep (see "Note: power"). The job carries on when it wakes.
   - A message ending in "stopping so no wrong numbers are written" means an export
     changed shape (a column was added, removed or retyped). Do **not** re-run yet: go to
     section 2a.
   - "No space left on device", or Docker stopping, means the disk is full. Free space
     first (see the note at the end).
   - Anything else: fix the cause, then go on.
3. **Run the same command again.** Every step replaces whole months, so the re-run does
   not double anything.
4. **Check the counts:**

   ```powershell
   docker compose exec spark spark-submit /home/jovyan/work/jobs/check_counts.py
   ```

   Every line must say `balanced = true`. The job exits with an error if one does not.
5. **Clean up what the stopped run left behind.** Files it wrote before it stopped belong to
   no version, so nobody reads them, but they take space. First list them, per table, with
   their size and when they can be removed:

   ```powershell
   docker compose exec spark spark-submit /home/jovyan/work/jobs/find_leftovers.py
   ```

   Remove them once the stopped run is **at least 24 hours old**, and only while no other
   job is running:

   ```powershell
   docker compose exec spark spark-submit /home/jovyan/work/jobs/maintain_tables.py
   ```

   The job refuses anything under 24 hours (`--orphan-minutes 1440`, the default), which is
   also Iceberg's own limit. A running job's new files look unused until it finishes, so a
   shorter limit could delete them.

### 2a. An export changed shape

The export check runs before anything is written, so the tables are untouched.

1. The message lists the file, and each column that is missing, extra or retyped.
   The check compares column names and types only. A change of meaning with the same
   type (for example a discount sent in pesewas instead of cedis) passes it. After any
   export in a new format, compare that month's revenue with the month before.
2. Never edit, move or delete the raw export. It is evidence.
3. Ask whoever sends the export whether the change is intended.
   - **If it is a mistake:** wait for a corrected export, then re-run.
   - **If it is the new format:** add it to `work/jobs/kloudkart/schemas.py` and to the
     check in `guard.py`, test on the dev copy, then re-run.

## 3. Re-run one month safely

1. Reprocess the month. Only that month's rows change:

   ```powershell
   docker compose exec spark spark-submit /home/jovyan/work/jobs/reprocess_month.py --month 2025-11
   ```

   This reads only the folders that can hold that month. That is the month's own folders,
   plus the next month's folder (old storefront) or up to 10 days of the next month
   (new storefront), because events arrive late. It then replaces that month in events,
   order lines, rejected rows and the hourly table, re-applies Finance's corrections and
   rebuilds the promotion report.
2. Prove it matches a full rebuild. This compares the month with the `full_build` tag (the
   last full rebuild) in both directions. It exits with an error if any row differs:

   ```powershell
   docker compose exec spark spark-submit /home/jovyan/work/jobs/compare_month.py --month 2025-11
   ```

3. Check the counts (section 2, step 4).

## 4. Roll a table back to a known good version

1. Find the version to go back to with `show_runs.py` (section 1). These named versions
   (tags) are kept even when old versions are cleaned up:

   | Tag | Where | What it is |
   |---|---|---|
   | `full_build` | events, order_lines, hourly_activity | the last complete full rebuild |
   | `before_corrections` | order_lines | the order lines before Finance's corrections |
   | `after_corrections` | order_lines | the order lines just after the corrections |

2. Roll back, by tag or by version number:

   ```powershell
   docker compose exec spark spark-submit /home/jovyan/work/jobs/rollback_table.py --table events --tag full_build
   docker compose exec spark spark-submit /home/jovyan/work/jobs/rollback_table.py --table events --version 1234567890
   ```

   It prints the version the table was on before. Keep that number: rolling back to it
   undoes the rollback.
3. **Roll related tables back together.**
   - `hourly_activity` and `promo_performance` are built from `events` and `order_lines`.
     After rolling either of those back, roll the other two back to the same point, or
     rebuild them by reprocessing the affected months (section 3).
   - Mixing versions gives numbers that match neither.
4. Check the counts (section 2, step 4).

## Note: the disk

Spark keeps temporary work files while it runs. On this laptop a full rebuild with the old
one-pass settings filled drive C and stopped Docker. To recover:

1. Close Docker Desktop and run `wsl --shutdown`.
2. Start Docker Desktop again.
3. Delete Spark's leftover temporary files. This is safe only when no job is running:

   ```powershell
   docker compose exec spark bash -c 'rm -rf /tmp/blockmgr-* /tmp/spark-*'
   ```

Keep at least 10 GB free on drive C. A full rebuild uses a few GB of temporary files, and
maintenance writes a new copy of every file it merges before it deletes the old one. On
18 December, maintenance with about 3 GB free filled the disk and stopped Docker.

## Note: power

A laptop that sleeps freezes every running job. On 18 December the battery ran low during
`evolve_tables.py` and Windows slept for 67 minutes. The job carried on when the laptop
woke and finished correctly, but its run time was meaningless. On battery, Windows also
slows the processor, so timed runs are slower.

- Keep the laptop plugged in for any long or timed run.
- If a job has written nothing for a long time, check whether Windows slept:

  ```powershell
  Get-WinEvent -FilterHashtable @{LogName='System'; ProviderName='Microsoft-Windows-Kernel-Power'} -MaxEvents 10
  ```

  Event 42 is "entering sleep"; event 107 is "resumed from sleep".
