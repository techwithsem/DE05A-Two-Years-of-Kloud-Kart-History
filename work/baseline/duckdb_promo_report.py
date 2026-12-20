"""the cheaper alternative: nana's promotion report on one machine with duckdb.

it applies the same fixes as the spark pipeline (event names, resent copies,
latest export, the app clock, finance's corrections) and compares each promotion
with the same hours on ordinary days. it runs in the 2 gb "laptop" container.
"""

import argparse
import csv
import tempfile
import time
from pathlib import Path

import duckdb

# what the laptop container allows: 2 gb in all, so leave room for python itself
MEMORY_LIMIT = "1500MB"
THREADS = 2
# the most memory the container has used since it started, kept by linux
MEMORY_PEAK = Path("/sys/fs/cgroup/memory.peak")

# the cleaning and the report, as one series of sql steps over the raw exports
STEPS = {
    "events": """
        CREATE TEMP VIEW events AS
        SELECT event_id, event_ts::TIMESTAMP AS event_ts, product_id,
               CASE event_type WHEN 'page_view' THEN 'view'
                               WHEN 'cart_add' THEN 'add_to_cart'
                               ELSE event_type END AS event_type
        FROM old_events
        UNION ALL
        SELECT event_id, event_ts::TIMESTAMP, product_id, event_type FROM new_events
    """,
    "event hours": """
        CREATE TEMP TABLE event_hours AS
        WITH unique_events AS (
            SELECT event_id, any_value(event_type) AS event_type,
                   any_value(event_ts) AS event_ts, any_value(product_id) AS product_id
            FROM events GROUP BY event_id
        )
        SELECT date_trunc('hour', e.event_ts) AS hour_start,
               CASE WHEN grouping(p.category) = 1 THEN 'ALL'
                    ELSE coalesce(p.category, 'no product') END AS category,
               count(*) FILTER (WHERE e.event_type = 'view') AS views,
               count(*) FILTER (WHERE e.event_type = 'add_to_cart') AS cart_adds,
               count(*) FILTER (WHERE e.event_type = 'purchase') AS purchases
        FROM unique_events e LEFT JOIN products p USING (product_id)
        GROUP BY GROUPING SETS ((1, p.category), (1))
    """,
    "order lines": """
        CREATE TEMP TABLE lines AS
        WITH latest AS (
            SELECT * FROM raw_orders
            QUALIFY row_number() OVER (
                PARTITION BY order_id, line_no ORDER BY exported_at DESC) = 1
        ),
        fixed AS (
            SELECT * REPLACE (
                CASE WHEN channel = 'app'
                      AND (order_ts - INTERVAL 1 HOUR)::DATE
                          BETWEEN DATE '2025-03-01' AND DATE '2026-04-30'
                     THEN order_ts - INTERVAL 1 HOUR ELSE order_ts END AS order_ts)
            FROM latest
        ),
        fixes AS (
            SELECT order_id, line_no, any_value(correct_discount_ghs) AS discount
            FROM (SELECT DISTINCT order_id, line_no, correct_discount_ghs FROM corrections)
            GROUP BY ALL HAVING count(*) = 1
        )
        SELECT f.order_id, f.status, f.order_ts, p.category,
               coalesce(x.discount, f.discount_ghs) AS discount_ghs,
               f.quantity * f.unit_price_ghs - coalesce(x.discount, f.discount_ghs) AS revenue_ghs
        FROM fixed f
        LEFT JOIN fixes x USING (order_id, line_no)
        LEFT JOIN products p USING (product_id)
    """,
    "order hours": """
        CREATE TEMP TABLE order_hours AS
        SELECT date_trunc('hour', order_ts) AS hour_start,
               CASE WHEN grouping(category) = 1 THEN 'ALL'
                    ELSE coalesce(category, 'no product') END AS category,
               count(DISTINCT order_id) AS orders,
               sum(revenue_ghs) AS revenue_ghs,
               sum(discount_ghs) AS discount_ghs
        FROM lines WHERE status IN ('delivered', 'pending')
        GROUP BY GROUPING SETS ((1, category), (1))
    """,
    "hourly": """
        CREATE TEMP TABLE hourly AS
        SELECT hour_start, category,
               coalesce(views, 0) AS views, coalesce(cart_adds, 0) AS cart_adds,
               coalesce(purchases, 0) AS purchases, coalesce(orders, 0) AS orders,
               coalesce(revenue_ghs, 0) AS revenue_ghs, coalesce(discount_ghs, 0) AS discount_ghs
        FROM event_hours FULL JOIN order_hours USING (hour_start, category)
    """,
    "promotion hours": """
        CREATE TEMP TABLE cells AS
        SELECT p.promo_code, p.category, w.weeks_back,
               h.promo_hour - to_weeks(w.weeks_back::INTEGER) AS hour_start
        FROM promotions p
        CROSS JOIN range(5) AS w(weeks_back)
        CROSS JOIN LATERAL (
            SELECT unnest(generate_series(
                p.starts_at_local::TIMESTAMP,
                p.ends_at_local::TIMESTAMP - INTERVAL 1 HOUR,
                INTERVAL 1 HOUR)) AS promo_hour
        ) AS h
    """,
    "report": """
        CREATE TEMP TABLE report AS
        WITH open_days AS (
            SELECT DISTINCT hour_start::DATE AS day FROM hourly WHERE category = 'ALL'
        ),
        promo_days AS (SELECT DISTINCT hour_start::DATE AS day FROM cells WHERE weeks_back = 0),
        usable AS (
            SELECT c.* FROM cells c
            WHERE c.weeks_back = 0
               OR (c.hour_start::DATE IN (SELECT day FROM open_days)
                   AND c.hour_start::DATE NOT IN (SELECT day FROM promo_days))
        ),
        totals AS (
            SELECT u.promo_code, u.weeks_back,
                   sum(coalesce(h.views, 0)) AS views,
                   sum(coalesce(h.cart_adds, 0)) AS cart_adds,
                   sum(coalesce(h.purchases, 0)) AS purchases,
                   sum(coalesce(h.orders, 0)) AS orders,
                   sum(coalesce(h.revenue_ghs, 0)) AS revenue_ghs,
                   sum(coalesce(h.discount_ghs, 0)) AS discount_ghs
            FROM usable u LEFT JOIN hourly h USING (hour_start, category)
            GROUP BY ALL
        )
        SELECT d.promo_code, d.views, d.cart_adds, d.purchases, d.orders,
               d.revenue_ghs, d.discount_ghs,
               count(b.weeks_back) AS ordinary_days_used,
               round(avg(b.views), 2) AS usual_views,
               round(avg(b.orders), 2) AS usual_orders,
               round(avg(b.revenue_ghs), 2) AS usual_revenue_ghs
        FROM totals d LEFT JOIN totals b ON b.promo_code = d.promo_code AND b.weeks_back > 0
        WHERE d.weeks_back = 0
        GROUP BY ALL ORDER BY d.promo_code
    """,
}


def options() -> argparse.Namespace:
    """read the data folder and where to write the report."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", default="/home/jovyan/data/history")
    parser.add_argument("--out", default="/home/jovyan/work/logs/duckdb_report.csv")
    parser.add_argument(
        "--copies", type=int, default=1, help="read the history n times (3 = triple)"
    )
    parser.add_argument(
        "--memory-limit",
        default=MEMORY_LIMIT,
        help=f"most memory duckdb may use (default {MEMORY_LIMIT}, for the 2 gb laptop)",
    )
    parser.add_argument(
        "--threads", type=int, default=THREADS, help=f"cores to use (default {THREADS})"
    )
    parser.add_argument(
        "--spill-limit", help="most disk to use for data that does not fit in memory, e.g. 6GB"
    )
    return parser.parse_args()


def with_copies(
    relation: duckdb.DuckDBPyRelation, copies: int, id_column: str
) -> duckdb.DuckDBPyRelation:
    """the rows once, or for a load test once per copy, each extra copy with new ids."""
    every = relation
    for copy in range(2, copies + 1):
        renamed = relation.project(f"* REPLACE ({id_column} || '~{copy}' AS {id_column})")
        every = every.union(renamed)
    return every


def register_sources(con: duckdb.DuckDBPyConnection, root: str, copies: int) -> None:
    """name each raw export so the sql steps can use it."""
    old = con.read_parquet(f"{root}/clickstream/year=*/month=*/*.parquet")
    with_copies(old, copies, "event_id").create_view("old_events")
    new = con.read_parquet(f"{root}/clickstream/ingest_date=*/*.parquet")
    with_copies(new, copies, "event_id").create_view("new_events")
    # the two order systems typed customer_id differently; read them together by name
    orders = con.read_parquet(f"{root}/orders/export_date=*/*.parquet", union_by_name=True)
    with_copies(orders, copies, "order_id").create_view("raw_orders")
    con.read_parquet(f"{root}/reference/products.parquet").create_view("products")
    con.read_csv(f"{root}/reference/promotions.csv").create_view("promotions")
    con.read_csv(f"{root}/corrections/finance_corrections.csv").create_view("corrections")


def save(con: duckdb.DuckDBPyConnection, out: str) -> int:
    """write the report to a csv file and return how many promotions it holds."""
    result = con.execute("SELECT * FROM report")
    names = [column[0] for column in result.description]
    rows = result.fetchall()
    Path(out).parent.mkdir(parents=True, exist_ok=True)
    with Path(out).open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(names)
        writer.writerows(rows)
    return len(rows)


def peak_memory_mb() -> str:
    """the container's peak memory in mb, or a note when linux does not report it."""
    if not MEMORY_PEAK.exists():
        return "not reported"
    return f"{int(MEMORY_PEAK.read_text(encoding='utf-8')) / 1024 / 1024:.0f} mb"


def main() -> None:
    """run every step, timing each, then print the peak memory used."""
    args = options()
    started = time.perf_counter()
    # a private folder for data that does not fit in memory, removed at the end
    with tempfile.TemporaryDirectory(prefix="duckdb_spill_") as spill:
        config: dict[str, str | bool | int | float | list[str]] = {
            "memory_limit": args.memory_limit,
            "threads": args.threads,
            "temp_directory": spill,
            # row order does not matter here, and keeping it costs memory
            "preserve_insertion_order": False,
        }
        if args.spill_limit:
            # stop with an error instead of filling the disk
            config["max_temp_directory_size"] = args.spill_limit
        con = duckdb.connect(config=config)
        con.execute("SET TimeZone = 'UTC'")
        register_sources(con, args.data, args.copies)
        for step, sql in STEPS.items():
            step_started = time.perf_counter()
            con.execute(sql)
            print(f"  {step:<16} {time.perf_counter() - step_started:8.1f} s", flush=True)
        promotions = save(con, args.out)
        con.close()
    print(f"wrote {promotions} promotions to {args.out}")
    print(f"total {time.perf_counter() - started:.1f} s, peak memory {peak_memory_mb()}")


if __name__ == "__main__":
    main()
