# Data findings: what is wrong with two years of Kloud Kart exports

All numbers are from the full history (cohort data, generated at full scale): 9,255 files,
2.16 GB. Every number comes from `work/jobs/explore_data.py`, which reads the raw exports
only, never the cleaned tables. "Check n" below is its numbered output, in
`work/logs/explore_full.log`.

Findings are ranked by **how badly each would mislead the promotion numbers** if nobody
caught it.

## Ranked findings

### 1. The event names changed at the platform switch

- **What:** from 14 July 2025 the new storefront writes `view` and `add_to_cart`. The old
  one wrote `page_view` and `cart_add`. Adwoa's script only counts the old names.
- **How found:** check 1 (event types by storefront).
- **Rows:** 54,353,439 `view` and 7,415,279 `add_to_cart` events, 67% of all views and
  cart adds.
- **Effect if missed:** every promotion after the switch (43 of the 74) shows zero views
  and zero cart adds, and no view-to-buy rate. Those promotions look like total failures.
- **What the pipeline does:** maps the old names to the new ones with built-in Spark
  functions (`events.unify_old`). Unknown names would be rejected with a reason.

### 2. November 2025, the Black Friday month, was exported twice

- **What:** `export_date=2025-12-02` and `export_date=2026-01-05` both hold all of
  November's order lines. The second export settles lines that were still `pending` in
  the first.
- **How found:** check 9 (lines exported more than once, by export and status).
- **Rows:** 220,811 lines in each export. The first had 31,012 `pending`; the second has none.
- **Effect if missed:** every November order counted twice, so Black Friday 2025's orders
  and revenue double.
- **What the pipeline does:** keeps the newest export of each `(order_id, line_no)`. The
  220,811 older copies go to `rejected_rows` as "replaced by a later export of the same line".

### 3. App orders were recorded one hour late for 14 months

- **What:** from 1 March 2025 to 30 April 2026, app order times are exactly one hour after
  the purchase event. Web and WhatsApp orders are about 20 seconds after it.
- **How found:** check 10 (seconds from purchase event to recorded order time, per
  channel). App lines over 30 minutes late have a median of 3,620 s; every other group
  has a median of 20 s.
- **Rows:** 1,369,287 app order lines.
- **Effect if missed:** a 2-hour flash sale loses the app orders of its first hour to the
  hour before it, and gains orders from the hour after it. For a 2-hour window, that is
  half of the app orders in the wrong place. Flash sale revenue and order lift are wrong
  in both directions.
- **What the pipeline does:** moves those app orders back one hour (`orders._fix_clock`).
  It keeps the recorded time in `order_ts_recorded`, so the fix can always be checked.

### 4. Discounts never recorded on FS2603A app orders (Finance's corrections)

- **What:** Finance's correction list says 1,884 app order lines in promotion FS2603A were
  saved with a discount of 0.
- **How found:** check 12 (correction rows: repeated, pointing at missing lines, by reason).
  The effect comes from `show_correction_effect.py`, which reads the order lines before and
  after the corrections by time travel.
- **Rows:** 1,891 correction rows: 1,882 usable, 2 rows pasted twice (4 rows in all), and
  5 "customer complaint refund" rows for order lines that do not exist.
- **Effect if missed:** FS2603A's revenue after discount is overstated by
  **GHS 347,582.51**: GHS 1,390,310.15 recorded against GHS 1,042,727.64 corrected, 33% too high.
- **What the pipeline does:** merges the 1,884 corrections into `order_lines` and records
  Finance's reason on each line. The 7 unusable rows go to `rejected_rows` with their reason.

### 5. February 2026 events were sent twice

- **What:** `ingest_date=2026-02-16/part-00001-resend.parquet` re-delivers events that had
  already arrived in the 10 to 15 February folders. The copies are identical.
- **How found:** check 8 (event ids that arrived more than once, by file).
- **Rows:** 429,495 extra copies.
- **Effect if missed:** views, cart adds and purchases for 10 to 12 February are about
  double. That inflates promotions in those days, and the "usual" numbers of promotions in
  the following four weeks.
- **What the pipeline does:** keeps one row per `event_id`. Each extra copy goes to
  `rejected_rows` as "resent copy of an event already loaded" (see ADR 0003).

### 6. The switch weekend has almost no activity (12 and 13 July 2025)

- **What:** on 12 and 13 July 2025 there is activity in one hour of each day (201 and 68
  views) and no orders at all. Days around them have about 90,000 views and 3,000 orders.
- **How found:** check 14 found no fully empty day. A query of `hourly_activity` around the
  switch found the two near-empty days, each with one hour of data.
- **Effect if missed:** the shop was down, so the data is right. But if these count as
  "ordinary days", the usual numbers for promotions 1 to 4 weeks later drop, and their
  lift is inflated.
- **What the pipeline does:** a day counts as ordinary only if it has activity in at least
  12 of its 24 hours (`settings.OPEN_HOURS`). A test proves an outage day is left out.

### 7. Which order statuses are revenue

- **What:** lines are `delivered`, `pending`, `cancelled` or `returned`. Adwoa's script
  counts everything except `cancelled`, so returned goods count as revenue.
- **How found:** check 11 (status by order age at export time). Every `pending` line was
  made in the 7 days before its export; older lines are never pending.
- **Rows (clean table):** delivered 4,104,608, pending 554,092, cancelled 272,342,
  returned 158,437.
- **Effect if missed:** counting returned lines overstates revenue by 158,437 lines'
  worth. Dropping `pending` would understate the most recent week of each export.
- **What the pipeline does:** revenue counts `delivered` and `pending`
  (`settings.KEPT_STATUSES`). Pending lines are recent orders not yet delivered. The
  November double export shows what becomes of them: of the 31,012 lines pending in the
  first export, 28,123 (91%) were delivered, 1,751 cancelled and 1,138 returned by the
  second. Cancelled and returned lines stay in the table but are not revenue.

### 8. Folders are filed by arrival, not by when the event happened

- **What:**
  - **Old storefront:** files events by month of arrival (`year=/month=`).
  - **New storefront:** files them by day of arrival (`ingest_date=`).
  - Some events arrive late.
- **How found:** checks 5 and 6.
  - 158,061 old events sit in the next month's folder.
  - New events arrive up to 7 days late: 7,927,800 one day late, 124 seven days late.
- **Effect if missed:** reading "one month" as one folder loses the late events at every
  month boundary, and puts them in the wrong month.
- **What the pipeline does:** for a month, it reads the month's own folder plus the next
  month's folder (old storefront), or up to 10 days into the next month (new storefront).
  It then keeps rows by event time. The full rebuild's row count check re-reads every
  folder, so an event later than that window would show as unbalanced.

### 9. Prices changed from cedis to pesewas

- **What:** the new storefront writes `price_pesewas`, a whole number 100 times the cedi price.
- **How found:** check 2 (typical new price divided by typical old price for the same
  product): 100.0.
- **Rows:** every new-storefront event with a price.
- **Effect if missed:** event prices after the switch are 100 times too high. Promotion
  revenue comes from order lines, which are in cedis in both systems, so the report itself
  is not affected. Any price analysis of events would be.
- **What the pipeline does:** `price_pesewas / 100` as a decimal (never a float), in
  `price_ghs`.

### 10. Anonymous shoppers and customer ids changed shape

- **What:**
  - **Anonymous shoppers:** the old storefront writes a not-logged-in shopper as null;
    the new one writes 0.
  - **Customer ids:** the old order system's ids are numbers (1 to 99,999); the new one
    writes text (`C0000001` to `C0300000`).
- **How found:** checks 3 and 17.
- **Rows:** 22,725,749 new events with customer 0; every order line after 2 August 2025.
- **Effect if missed:** "customer 0" becomes the biggest shopper, and customer joins across
  the switch fail. Promotion counts are not customer-based, so the report is not affected.
- **What the pipeline does:** 0 becomes null; `C0012345` becomes the number 12345. Any id
  that is not a number would be rejected.

### 11. Thousands of tiny files after the switch (performance, not correctness)

- **What:** from 14 July to 13 October 2025 each day folder holds 96 files of about 1,233
  rows each. Other days hold one file.
- **How found:** check 7.
- **Rows:** 92 folders, 8,832 files.
- **Effect:** none on the numbers. The first full run read those months as about 1,000
  tasks each, and wrote them as about 1,000 files of 80 KB per month (see
  `docs/runtime_report.md`).
- **What the pipeline does:** caps a month at 16 tasks, so a month lands in a few files.
  Compaction merges what is left.

## Row count table

Every raw row ends up in a clean table or in `rejected_rows` with a reason. The pipeline
checks this on every run, per source and per month (`row_counts` table, all `balanced = true`).

| Source | Raw rows | Removed, with reason | Clean rows |
|---|---:|---|---:|
| Events | 107,923,388 | 429,495 "resent copy of an event already loaded" | 107,493,893 |
| Order lines | 5,310,290 | 220,811 "replaced by a later export of the same line" | 5,089,479 |
| Finance corrections | 1,891 | 5 "order line not found", 2 "repeated row in the correction list" | 1,884 applied |

The same rows checked:
- 107,493,893 + 429,495 = 107,923,388
- 5,089,479 + 220,811 = 5,310,290
- 1,884 + 7 = 1,891

The other rejection rules (missing id, missing time, unknown event type, missing product,
negative price, impossible discount, customer id not a number) found **0 rows** in this
history. They stay in place for future exports.

Of the 5,089,479 clean order lines, 4,658,700 (`delivered` and `pending`) count as
revenue. The 272,342 cancelled and 158,437 returned lines stay in the table but are not revenue.

## Looked wrong, but is fine (the decoys)

| What looked wrong | Why it is fine | Proof |
|---|---|---|
| Old times have no timezone; new ones are UTC | Ghana is UTC+0 all year, with no daylight saving. Both storefronts peak at the same hours (20, 19, 21, 18), so there is no hidden shift | check 4 |
| Zero-price `FREEGIFT` lines | Real free gifts: 11,637 lines, all with promo code `FREEGIFT`. Every zero-price line is one of them | check 13 |
| One customer buying 20 to 200 units at a time | One reseller account (customer 100001 / C0100001): 37,063 lines. A real customer, kept | check 13 |
| Customers in Lagos | About 6% of order lines both before (79,586) and after (186,359) the switch. A steady share, so a real market, not a data error | check 20 |
| One product far more popular than the rest | Product 10846 has 14.4% of all events and 10043 has 11.6%. Real demand. It could slow a shuffle join (ADR 0004), but the joins are broadcast | check 15 |
| Searches with no product and no price | All 6,751,325 searches have neither, by design. No other event type is ever missing a product | check 18 |
| Products that launched part way through | 148 products launched during the history, so they have no early sales. That is expected. 32 of them show 403 orders before their catalogue launch date (up to 543 days early), so `launched_on` is wrong for those 32. The pipeline does not use `launched_on`, so no number changes | check 19 and a query |
| 470 events dated 1 October 2026, after the last export month | Sessions that crossed midnight on 30 September. They are real events, kept in a month of their own | row counts |
| Two promotions last 24 hours, not 2 | `BLACKFRI24` and `BLACKFRI25`, Black Friday sales. Every promotion starts and ends on the hour, which the hourly report relies on | check 16 |
| The two-day gap in July 2025 | Not missing data: the shop was down for the platform switch (finding 6). It is real, and only needs leaving out of the "ordinary day" baseline | finding 6 |
