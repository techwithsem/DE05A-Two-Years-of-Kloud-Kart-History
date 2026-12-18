# ADR 0001: Does this job need distributed processing?

- **Status:** draft: numbers to be filled in from the measurements
- **Date:** 2026-12-17

## Context

- **Today's volume (measured):** 2.16 GB of raw Parquet and CSV in 9,255 files, holding
  108 million storefront events and about 5 million order lines over 24 months.
- **Targets:** a full rebuild in under 20 minutes; one month reprocessed in under 3 minutes.
- **Machine:** one laptop, 15.8 GB of memory. Spark is pinned to 4 CPUs and 6 GB; the
  "laptop" baseline container to 2 CPUs and 2 GB. No cloud budget.

## The alternatives, actually run

| Data | Tool | Machine | Time | Peak memory | Result |
|---|---|---|---|---|---|
| scale 0.02 | Adwoa's pandas script | 2 CPUs, 2 GB | _ | _ | _ |
| scale 0.1 | Adwoa's pandas script | 2 CPUs, 2 GB | _ | _ | _ |
| scale 0.25 | Adwoa's pandas script | 2 CPUs, 2 GB | _ | _ | _ |
| scale 0.5 | Adwoa's pandas script | 2 CPUs, 2 GB | _ | _ | _ |
| full (today) | Adwoa's pandas script | 2 CPUs, 2 GB | _ | _ | _ |
| full (today) | DuckDB, same cleaning and report | 2 CPUs, 2 GB | _ | _ | _ |
| 3 x today | DuckDB | 2 CPUs, 2 GB | _ | _ | _ |
| full (today) | Spark pipeline | 4 CPUs, 6 GB | _ | _ | _ |
| 3 x today | Spark pipeline | 4 CPUs, 6 GB | _ | _ | _ |

## The flip point

_

## Decision

_

## Consequences

_
