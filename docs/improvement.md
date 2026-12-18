# Improvement beyond the brief: the export check

## What it is

Before the pipeline reads anything, `work/jobs/kloudkart/guard.py` checks every raw file
against the columns the pipeline expects. If anything has changed, the run stops with a
plain message and writes nothing. The check covers:

- **Event files:** each one is checked against the schema of the storefront that wrote it,
  chosen by its folder (`year=/month=` for the old storefront, `ingest_date=` for the new one).
- **Order files:** each one is checked against the schema of the order system that exported
  it, chosen by its `export_date`.
- **The product list and the two CSV files** (promotions and corrections).
- **The top folder:** anything unexpected dropped next to the history.

The message names the file and every column that is missing, extra or retyped, for example:

```text
.../orders/export_date=2026-10-02/part-00000.parquet: column discount_ghs is string,
expected decimal128(12, 2). stopping so no wrong numbers are written.
```

It reads only each file's footer, the small block that lists the columns. This takes about
10 seconds for the whole two-year history (9,255 files) and runs first in every job:
`build_history.py`, `reprocess_month.py` and the rest.

## Why it matters

Spark reads Parquet by column name, with the schema written in our code. If an export
renames a column, Spark does not fail: the old name comes back as empty values. A renamed
`discount_ghs` turns every discount into "no discount". Revenue after discount then goes
up, every promotion looks better than it was, and nothing in the run looks wrong. A
retyped column can fail late, after some tables were already rewritten, or quietly turn
values into nulls.

This is exactly the second incident drill: "drop a new export with one column changed". The
brief says the pipeline must handle it or stop clearly, and that silently producing wrong
numbers is the failure being tested. Without the check, the pipeline would fail that test
on a renamed column.

| Who | What it is worth |
|---|---|
| **Nana** | A promotion report that is never built from an export the pipeline does not understand. A changed export costs a delayed report, never a wrong one. |
| **Adwoa** | Her tables do not change at all on a bad day. The check runs before any write, so yesterday's numbers stay in place and stay correct. |
| **Lab 5B** (the streaming pipeline that will read these tables) | The same expected columns in `schemas.py` describe what the tables were built from. The streaming job can reuse the check on each new file before it is read. |
| **Whoever is on call** | The message says which file, which column, and what changed. The runbook (`docs/runbooks/recovery.md`, section 2a) says what to do next. |

## How it was tested

- `work/tests/test_guard.py` writes small Parquet files with a retyped column, and
  compares column lists with a renamed column, then checks that the message names them.
- A live check on a copy of the dev data (never the raw exports) is recorded below.

## Cost and limits

- About 10 seconds of every full run.
- It checks column names and types, not values. A column that keeps its name but changes
  meaning (for example prices sent in pesewas under the old cedi column) passes the check.
  The row count check and the data findings checks (`explore_data.py`) are the safety
  net there.
- An intended format change needs a code change in `schemas.py` before the next run. That
  is deliberate: someone has to decide what the new column means.
