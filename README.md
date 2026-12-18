# Two Years of Kloud Kart History

Batch pipeline (Spark 4.1 and Iceberg 1.11) that turns two years of raw Kloud Kart exports
into clean tables and one promotion report. The report answers the question Nana asked:
did the promotions actually bring in more shoppers and money than an ordinary day?

Everything runs on one machine in Docker, inside the pinned limits: 4 CPUs and 6 GB for
Spark, 2 CPUs and 2 GB for the "laptop" baseline.

## What is where

| Path | What it is |
|---|---|
| `work/jobs/kloudkart/` | the pipeline code, one file per job step |
| `work/jobs/*.py` | the commands you run (listed below) |
| `work/baseline/duckdb_promo_report.py` | the same report on one machine with DuckDB, for comparison |
| `work/tests/` | tests for the rules that decide the numbers |
| `docs/data_findings.md` | every problem found in the raw data, ranked, with the row count table |
| `docs/runtime_report.md` | the measurements: pandas failure, Spark runs, tuning, file layout |
| `docs/decisions/` | the decision records (ADRs) |
| `docs/memo_to_nana.md` | the one-page answer for Nana |
| `docs/improvement.md` | the improvement built beyond the brief |
| `docs/runbooks/recovery.md` | how to check, recover, re-run a month and roll back |
| `docs/postmortems/` | write-ups of the incident drills |
| `docs/evidence/` | Spark UI screenshots and run logs |

## Setup

1. Copy `resources Module 05/resources Module 05A/.env.example` to `.env` in the project root. Set `COHORT` to your cohort name and `JUPYTER_TOKEN` to
   a long random string of your own. `.env` is never committed.
2. Start the containers:

   ```powershell
   docker compose up -d
   docker compose --profile history up -d spark-history     # history server on port 18080
   ```

3. Generate the data. The dev copy is small, for building and testing. The full history
   is about 2 GB and takes about 8 minutes:

   ```powershell
   docker compose exec spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/dev --scale 0.02'
   docker compose exec spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/history'
   ```

In Git Bash, run `export MSYS_NO_PATHCONV=1` first, or Git Bash rewrites the `/home/...` paths.

## Running the pipeline

Every job reads `--data` (default `/home/jovyan/data/history`). Add
`--data /home/jovyan/data/dev` to use the dev copy.

| Command (after `docker compose exec spark spark-submit /home/jovyan/work/jobs/`) | What it does |
|---|---|
| `build_history.py` | rebuilds every table from the raw exports, two months of events per pass, then checks the row counts |
| `reprocess_month.py --month 2025-11` | rebuilds one month only |
| `compare_month.py --month 2025-11` | proves the month matches the last full rebuild |
| `check_counts.py` | checks raw rows = clean rows + rejected rows, for every month |
| `apply_corrections.py` | applies Finance's corrections again and refreshes the report |
| `show_correction_effect.py` | per promotion, what the corrections changed (by time travel) |
| `maintain_tables.py` | merges small files (last 90 days by day, older history by month), removes old versions and unused files, and prints what each step changed |
| `evolve_tables.py` | the mid-lab change: day partitions and the correction reason column |
| `show_runs.py` | did the last run finish? which run wrote each table version? |
| `find_leftovers.py` | lists data files a stopped run left behind, and when they can be cleaned up |
| `rollback_table.py --table events --tag full_build` | puts a table back on a known good version |
| `explore_data.py` | the checks behind `docs/data_findings.md` |

**Triple-volume test.** `build_history.py --copies 3` reads every export three times, each
extra copy with its own ids. Run it with `-e KK_NAMESPACE=lake.kk3x` after `exec`, so its tables go to
a separate namespace and `lake.kk` is not touched. The DuckDB baseline takes the same
`--copies` option.

The tables Adwoa queries live in the Iceberg namespace `lake.kk`:

| Table | One row per |
|---|---|
| `events` | storefront event, both platforms in one shape, prices in cedis |
| `order_lines` | order line, latest export only, clock fixed, corrections applied |
| `hourly_activity` | hour and category (plus an `ALL` row): views, cart adds, purchases, orders, revenue |
| `promo_performance` | promotion: its numbers, the usual numbers for the same hours, and the lift |
| `rejected_rows` | raw row that was left out, with the reason |
| `row_counts` | check run, month and source: raw, clean and rejected counts |
| `products`, `promotions` | the reference lists |

## Tests and code checks

Tests run inside the Spark container, after a one-time `pip install --user pytest`:

```powershell
docker compose exec spark bash -c 'export PYTHONPATH=/usr/local/spark/python:$(ls /usr/local/spark/python/lib/py4j-*-src.zip):/home/jovyan/work/jobs; python -m pytest -p no:cacheprovider /home/jovyan/work/tests'
```

The code checks run on the host, from a virtual environment with the tools in
`requirements-dev.txt` installed (`python -m pip install -r requirements-dev.txt`). They also run before every commit through `pre-commit`:

```powershell
.venv/Scripts/python.exe -m pre_commit run --all-files
```

The checks are:
- ruff: formatting and lint, with every rule turned on
- pylint at 10/10
- mypy in strict mode
- bandit, for security
- vulture, for dead code
- xenon, for complexity
- detect-secrets
