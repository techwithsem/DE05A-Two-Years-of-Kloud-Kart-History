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
| `work/baseline/` | the same report on one machine with DuckDB, for comparison, and the image it runs in |
| `work/tests/` | tests for the rules that decide the numbers |
| `work/logs/` | the raw output of every timed run the docs cite; `work/logs/README.md` says which log backs which claim |
| `docs/data_findings.md` | every problem found in the raw data, ranked, with the row count table |
| `docs/runtime_report.md` | the measurements: pandas failure, Spark runs, tuning, file layout |
| `docs/decisions/` | the decision records (ADRs) |
| `docs/memo.md` | the one-page answer for Nana |
| `docs/improvement.md` | the improvement built beyond the brief |
| `docs/runbooks/recovery.md` | how to check, recover, re-run a month and roll back |
| `docs/postmortems/` | write-ups of the incident drills |
| `docs/evidence/` | Spark UI evidence: run 4's stage summary from `stage_report.py`, and pictures of the history server pages behind the runtime report (run 4's stages and task times, run 7's spill) |
| `docker-compose.yml` | the provided compose file, with two changes: its 3 mounts of the lab's files point at `resources Module 05/resources Module 05A/`, and a `duckdb` service runs the DuckDB baseline |
| `.env.example` | the settings Docker Compose reads; copy it to `.env` |
| `resources Module 05/resources Module 05A/` | the lab's own files, unchanged: generator, Adwoa's script, Spark settings, the original `.env.example` |
| `.github/workflows/checks.yml` | runs every code check and every test on each push |

## Requirements

- Docker Desktop with at least 10 GB of memory and 4 CPUs for its Linux VM. Spark is pinned
  to 4 CPUs and 6 GB, and the baseline containers to 2 CPUs and 2 GB.
- **At least 15 GB free on the drive Docker uses.** The history is about 2 GB, the tables
  about 3.5 GB, and Spark's temporary files need room. Docker's disk image grows but never
  shrinks by itself, and Docker stops working when the drive fills.
- Python 3.13 or newer on the host, only for the code checks.

## Setup

1. Copy `.env.example` to `.env`. Set `COHORT` to your cohort name and `JUPYTER_TOKEN` to a
   long random string of your own. `.env` is never committed.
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

## From nothing to every table, in order

Each command goes after `docker compose exec spark spark-submit /home/jovyan/work/jobs/`:

1. `build_history.py`: every table from the raw exports, with Finance's corrections, the
   promotion report and the row count check (about 22 minutes).
2. `evolve_tables.py`: the mid-lab change (day partitions, the correction reason column).
   Run it once; later rebuilds keep it.
3. `maintain_tables.py`: compaction, old versions expired, unused files removed.
4. `reprocess_month.py --month 2025-11`, then `compare_month.py --month 2025-11`: one month
   rebuilt alone, and proof that it matches the full rebuild.
5. `show_runs.py` and `check_counts.py`: did every run finish, and does every row add up?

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
| `layout_tests.py` | writes the same events in several layouts (file count, size, compression, partitioning) and times Adwoa's main question on each, first run and repeat run |

`stage_report.py` needs no Spark. It reads the history server after a run:
`python work/jobs/stage_report.py --app latest --top 8 --save docs/evidence/run.json`.

## The baselines

Adwoa's pandas script, unchanged, in the 2 CPU / 2 GB "laptop" container. Set
`BASELINE_DATASET=dev` in `.env` for the small copy; the default is the full history:

```powershell
docker compose --profile baseline run --rm pandas
```

The same report in DuckDB, in its own container with the same 2 CPU / 2 GB limits. Its
image is the lab image with DuckDB added (`work/baseline/Dockerfile`, with the version
pinned in `work/baseline/requirements.txt`). Building it needs the network once; a run
gets no network at all. The report goes to `work/logs/duckdb_report.csv`:

```powershell
docker compose --profile baseline build duckdb
docker compose --profile baseline run --rm duckdb
```

Watch peak memory with `docker stats` in a second terminal. Exit code 137 means the
container ran out of memory.

**Triple-volume test.** `build_history.py --copies 3` reads every export three times, each
extra copy with its own ids. Run it with `-e KK_NAMESPACE=lake.kk3x` after `exec`, so its tables go to
a separate namespace and `lake.kk` is not touched. The DuckDB baseline takes the same
`--copies` option. Give it `--spill-limit 6GB` too: DuckDB writes what does not fit in
memory to temporary files, and with no cap they can fill the drive Docker uses. To give
DuckDB Spark's budget instead of the laptop's, set `DUCKDB_CPUS=4` and `DUCKDB_MEMORY=6g`
in `.env`, then:

```powershell
docker compose --profile baseline run --rm duckdb --data /home/jovyan/data/history --copies 3 --threads 4 --memory-limit 4500MB --spill-limit 6GB
```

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

Tests run inside the Spark container. It already has Spark, so it needs only the pinned
test tools from `work/tests/requirements.txt`, installed once:

```powershell
docker compose exec spark pip install --user -r /home/jovyan/work/tests/requirements.txt
```

Then run them. The table tests use Iceberg in a temporary folder, so they never touch
`lake.kk`:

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
- pip-audit, for known security holes in the pinned libraries:
  `python -m pip_audit -r requirements-dev.txt -r work/tests/requirements-ci.txt -r work/baseline/requirements.txt`

On every push, GitHub runs all of these and every test (`.github/workflows/checks.yml`).
The tests run there on Spark 4.1.2 with Iceberg 1.11 and Java 21, the versions in the lab
image, installed from `work/tests/requirements-ci.txt`. The run also fails if the tests
cover less than 67% of the pipeline code; they cover 70%. The rules that decide the numbers
(events, orders, promotions, rejected rows, Finance's corrections) and the table writes are
tested on small made-up data. Not unit-tested: the row count check, the file reading and
the job wiring, which the timed runs in `work/logs/` exercise on the real data.
