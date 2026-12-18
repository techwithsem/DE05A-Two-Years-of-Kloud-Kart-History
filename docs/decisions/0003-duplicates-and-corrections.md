# ADR 0003: How duplicates and Finance's corrections are applied

- **Status:** accepted
- **Date:** 2026-12-17

## Context

Three kinds of repeated or changed rows reach the pipeline. Each one changes promotion
numbers if it is handled wrongly.

1. **Resent events.** A February 2026 file (`part-00001-resend.parquet`) holds copies of
   events already delivered for 10 to 12 February. The copies are identical to the
   originals: same `event_id`, same values.
2. **A month of orders exported twice.** November 2025, the Black Friday month, appears in
   two exports (`export_date=2025-12-02` and `2026-01-05`). The second export gives the
   settled status of lines that were still `pending` in the first.
3. **Finance's correction list.** A CSV of lines whose discount was wrong, mostly app orders
   in promotion FS2603A where the discount was never recorded. It also has awkward rows:
   - rows pasted twice
   - "customer complaint refund" rows for orders that do not exist
   - and, possibly in future lists, two different amounts for the same line or a discount
     larger than the line itself

The raw exports are evidence and must not change. Every raw row must be accounted for.

## Decision

| Problem | What the pipeline does | Where the left-out rows go |
|---|---|---|
| Resent events | keep one row per `event_id` (`dropDuplicates`); the copies are identical, so it does not matter which one | each extra copy is written to `rejected_rows` with "resent copy of an event already loaded" |
| Month exported twice | keep one row per `(order_id, line_no)`: the one from the newest export (`row_number` ordered by `exported_at`) | older versions go to `rejected_rows` with "replaced by a later export of the same line" |
| Corrections | apply with one `MERGE INTO order_lines` on `(order_id, line_no)` after the lines are loaded. It sets the discount, the revenue after discount and (since the mid-lab change) `correction_reason` | unusable rows go to `rejected_rows` with their reason (below) |

How each awkward correction row is handled:

| Correction row | Rule | Why |
|---|---|---|
| Pasted twice (every column equal) | the first copy is used and the second is rejected as "repeated row" | the second copy changes nothing; using it twice is harmless, but counting it as applied would be wrong |
| Two different amounts for one line | both are rejected as "conflicting amounts" | there is no safe way to pick one; Finance must decide |
| Order line not found | rejected as "order line not found" | there is nothing to correct; it is reported, not guessed |
| Discount below zero or above the line's value | rejected as "impossible discount" | it would create negative revenue |

The full rebuild tags `order_lines` as `before_corrections` just before the merge, and as
`after_corrections` just after it. `show_correction_effect.py` reads both versions by time
travel and shows, per promotion, what the corrections changed.

The merge is safe to repeat. Running it twice sets the same values again and changes
nothing more. A reprocessed month gets its corrections re-applied in the same run.

## Alternatives rejected

- **Count every export and every event, and leave cleaning to Adwoa's queries.** This is
  cheaper to build, and it is what her pandas script does. It doubles Black Friday's orders
  and inflates 10 to 12 February views. Every analyst would have to repeat the fix, and the
  first one who forgets gets wrong numbers.
- **Keep the line with the "most final" status** (for example `delivered` over `pending`)
  instead of the newest export. Statuses can legitimately move backwards
  (`delivered` to `returned`), so "most final" needs a ranking that nobody owns. The
  newest export is the order system's own latest word.
- **Apply corrections while reading, as a view over uncorrected lines.** This leaves the
  table untouched and is easy to undo. But Finance asked for every corrected line to say
  why it changed, Adwoa would need the view in every query, and the "before and after"
  would have no recorded versions. The merge plus two tags gives the same ability to undo,
  through time travel.
- **Use the last copy of a repeated or conflicting correction.** Simple, but for conflicts
  it silently picks a number Finance never agreed.

## Consequences

- Every left-out row is in `rejected_rows` with a reason. The row count check proves that
  raw rows = clean rows + rejected rows, per source and month.
- Removing duplicates costs a shuffle per month, the largest single cost in the events step
  (see `docs/runtime_report.md`).
- **If the newest export is wrong** (for example a partial re-export), lines that exist only
  in the older export are still kept, because the rule works per line, not per export. But
  a wrong status in the newer export wins. The check would not catch that: the counts
  still add up. Finance would have to spot it.
- **If a rejected correction was in fact valid,** that line's revenue stays as recorded.
  The rejected row and its reason are in `rejected_rows`, so Finance can fix the list and
  re-run `apply_corrections.py`.
- **If identical-looking event copies ever differ** (a resend that fixed a value), keeping
  "any" copy could keep the unfixed one. Today the copies are identical. If they ever
  differ, the rule must change to "keep the latest file".
