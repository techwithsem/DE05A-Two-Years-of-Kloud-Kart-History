# ADR-001: Does this job need distributed processing?

## Context

- **Today's volume (measured):** 2.16 GB of raw Parquet and CSV in 9,255 files, holding
  108 million storefront events and about 5 million order lines over 24 months.
- **Targets:** a full rebuild in under 20 minutes; one month reprocessed in under 3 minutes.
- **Machine:** one laptop, 15.8 GB of memory. Spark is pinned to 4 CPUs and 6 GB; the
  "laptop" baseline container to 2 CPUs and 2 GB. No cloud budget.
- **What the job must produce:** not only the promotion report. The brief also asks for
  the clean tables Adwoa queries (in Iceberg), every rejected row with its reason, Finance's
  corrections shown before and after by time travel, and one month reprocessable alone.

## The alternatives, actually run

Peak memory is the container's, sampled every second. Triple volume is the history read
three times, each copy with its own ids (`--copies 3`). Logs are in `work/logs/`.

| Data | Tool | Machine | Time | Peak memory | Result |
|---|---|---|---:|---:|---|
| scale 0.02 | Adwoa's pandas script | 2 CPUs, 2 GB | 84 s | 1,455 MiB | finishes |
| scale 0.05 | Adwoa's pandas script | 2 CPUs, 2 GB | 70 s | 1,904 MiB | killed, out of memory |
| scale 0.1 | Adwoa's pandas script | 2 CPUs, 2 GB | 72 s | 1,890 MiB | killed, out of memory |
| scale 0.25, 0.5 | Adwoa's pandas script | 2 CPUs, 2 GB | not run | | 0.05 already fails |
| full (today) | Adwoa's pandas script | 2 CPUs, 2 GB | 59 s | 1,985 MiB | killed, out of memory |
| full (today) | DuckDB, same cleaning and report | 2 CPUs, 2 GB | 5 min 1 s | 1,610 MiB | finishes (report only) |
| 3 × today | DuckDB | 2 CPUs, 2 GB | about 6 min | its whole 1.3 GiB limit | out of memory |
| 3 × today | DuckDB | 4 CPUs, 6 GB | 6 min 42 s | 4,970 MiB, its 4.5 GB limit full | out of memory, after writing 5.6 GB to disk |
| full (today) | Spark pipeline | 4 CPUs, 6 GB | 22 min 50 s (best 21 min 56 s) | under 6 GB, 0 MB spilled | finishes, every table |
| 3 × today | Spark pipeline | 4 CPUs, 6 GB | 75 min 47 s | within 6 GB, 573 MB spilled to disk | finishes, every table, every count balanced |

## The flip point

- **Adwoa's pandas script** stops working at **5% of today's volume** on a 2 GB laptop.
  It loads every event into memory at once, so today's data is far past its limit.
- **DuckDB on the same laptop** builds today's report in 5 minutes, but not triple: its
  duplicate check runs out of memory, on 2 GB and on Spark's 6 GB alike. Its flip point
  lies between today's volume and three times it. A DuckDB version that removes
  duplicates a month at a time, as the Spark job does, was not tried.
- **Spark on the same 6 GB machine still finishes at triple volume,** in 75 min 47 s,
  3.3 times today's time. It starts spilling to disk there (573 MB), so triple volume is
  about where this one machine stops being comfortable, not where it fails.
- **No cluster was needed for anything measured.** Spark here runs in local mode on one
  machine; the "distribution" is 4 cores in one container.

## Decision

**No cluster.** Kloud Kart's history runs on one machine:

1. **The pipeline stays in Spark, in local mode, on one machine,** writing Iceberg tables.
   DuckDB is faster for the report alone. But the job also has to write the clean and
   rejected tables, audit the corrections by time travel, and replace one month at a time.
   Spark with Iceberg does all of that on the same 6 GB machine.
2. **Adwoa's pandas script is retired.** It cannot hold even a twentieth of today's data.
   For quick questions on one machine, a tool like DuckDB reading the clean tables is the
   natural replacement (not tested here).

## Alternatives rejected

- **A paid cluster** (for example a managed Spark service). Nothing measured needs more than
  one machine. It would add a monthly bill and an operations burden for a job that runs
  in about 23 minutes on a laptop.
- **DuckDB for the whole pipeline.** Fastest for the report, but it needs about 2 GB
  already at today's volume. The time travel, month reprocessing and the rejected-rows
  audit would have to be rebuilt by hand.
- **Keep pandas and buy a bigger laptop.** Its memory use grows with the data. It already
  fails at 5% of today's data in 2 GB. Scaling that up suggests something like 40 GB for
  today's volume (a rough extrapolation, not measured), with no room to grow.

## Consequences

- **The 20-minute target is missed by 2 to 3 minutes** on this laptop (runtime report).
  The job still finishes well inside a night, and one month can be redone alone.
- **The laptop is a fragile host.** On 18 December, a low battery, Windows paging and the
  disk filling up each slowed or stopped runs (runbook, notes on the disk and power).
  A small always-on server, still one machine, would remove those risks for far less
  than a cluster.
- **Triple volume still fits on one machine,** but in 76 minutes, not 20. Keeping a
  20-minute rebuild at that size would need about four times the cores and more memory
  (an estimate that assumes the time falls with the cores; not measured).
  That means a larger single machine (for example 16 cores and 32 GB), not a cluster.
- **What would change the decision:** a cluster makes sense only when one large machine
  can no longer finish the rebuild overnight. At the growth measured here (time in step
  with volume), that is far beyond three times today's data.
