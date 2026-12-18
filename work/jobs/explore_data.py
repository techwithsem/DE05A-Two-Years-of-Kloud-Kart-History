"""print the evidence behind every data finding in docs/data_findings.md.

reads the raw exports only (never the clean tables), so the numbers show what
was wrong before the pipeline touched anything.
"""

from collections.abc import Callable
from dataclasses import dataclass
from functools import cached_property

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from kloudkart import events, orders, sources
from kloudkart.cli import options
from kloudkart.session import get_spark
from kloudkart.settings import NEW_ORDER_EXPORTS_FROM, DataPaths

# a normal order is recorded within a minute of its purchase event
SLOW_RECORDING_SECONDS = 1800
# an export settles orders older than about a week
RECENT_ORDER_DAYS = 7
# quantities this large are bulk buys, not shoppers
BULK_QUANTITY = 20
# the two order systems, as pivot columns
_SYSTEMS: list[bool | float | int | str] = ["old", "new"]


@dataclass(frozen=True)
class Raw:
    """the raw exports, read once and shared by every check."""

    old_events: DataFrame
    new_events: DataFrame
    old_orders: DataFrame
    new_orders: DataFrame
    corrections: DataFrame
    promotions: DataFrame
    products: DataFrame

    @cached_property
    def events(self) -> DataFrame:
        """both storefronts' events in one shape."""
        return events.unify_old(self.old_events).unionByName(events.unify_new(self.new_events))

    @cached_property
    def lines(self) -> DataFrame:
        """both order systems' lines in one shape."""
        return orders.unify(self.old_orders, self.new_orders)


def read_raw(spark: SparkSession, paths: DataPaths) -> Raw:
    """read every source with its written-down schema."""
    return Raw(
        old_events=sources.old_events(spark, paths).withColumn("file", F.input_file_name()),
        new_events=sources.new_events(spark, paths).withColumn("file", F.input_file_name()),
        old_orders=sources.old_orders(spark, paths),
        new_orders=sources.new_orders(spark, paths),
        corrections=sources.corrections(spark, paths),
        promotions=sources.promotions(spark, paths),
        products=sources.products(spark, paths),
    )


def event_names(raw: Raw) -> DataFrame:
    """event type names written by each storefront."""
    old = raw.old_events.groupBy("event_type").count().withColumn("storefront", F.lit("old"))
    new = raw.new_events.groupBy("event_type").count().withColumn("storefront", F.lit("new"))
    return old.unionByName(new).orderBy("storefront", "event_type")


def price_unit(raw: Raw) -> DataFrame:
    """typical new price divided by typical old price for the same product (100 = pesewas)."""
    old = raw.old_events.groupBy("product_id").agg(F.median("price_ghs").alias("old_price"))
    new = raw.new_events.groupBy("product_id").agg(F.median("price_pesewas").alias("new_price"))
    ratio = F.try_divide(F.col("new_price"), F.col("old_price"))
    return old.join(new, "product_id").agg(F.median(ratio).alias("typical_ratio"))


def anonymous_shoppers(raw: Raw) -> DataFrame:
    """how each storefront writes a shopper who is not logged in."""
    return raw.old_events.agg(
        F.count_if(F.col("customer_id").isNull()).alias("old_null"),
        F.count_if(F.col("customer_id") == 0).alias("old_zero"),
    ).crossJoin(
        raw.new_events.agg(
            F.count_if(F.col("customer_id").isNull()).alias("new_null"),
            F.count_if(F.col("customer_id") == 0).alias("new_zero"),
        )
    )


def busiest_hours(raw: Raw) -> DataFrame:
    """top hours of the day per storefront; the same peak means no hidden timezone shift."""
    hour = F.hour("event_ts").alias("hour")
    return (
        raw.events.groupBy("source_platform", hour)
        .count()
        .orderBy("source_platform", F.desc("count"))
        .groupBy("source_platform")
        .agg(F.slice(F.collect_list("hour"), 1, 4).alias("top_4_hours"))
    )


def arrival_delay(raw: Raw) -> DataFrame:
    """days between an event and the new-storefront folder it was filed in."""
    late = F.datediff("ingest_date", F.to_date("event_ts")).alias("days_late")
    return raw.new_events.groupBy(late).count().orderBy("days_late")


def old_folder_month(raw: Raw) -> DataFrame:
    """old-storefront events filed in the folder of a later month."""
    folder = F.make_date("year", "month", F.lit(1))
    later = folder > F.to_date(F.date_trunc("month", "event_ts"))
    return raw.old_events.groupBy(later.alias("in_later_month_folder")).count()


def files_per_folder(raw: Raw) -> DataFrame:
    """how many files each new-storefront day folder holds (many tiny files = slow reads)."""
    per_folder = raw.new_events.groupBy("ingest_date").agg(F.count_distinct("file").alias("files"))
    return per_folder.groupBy("files").agg(
        F.count("*").alias("folders"), F.min("ingest_date"), F.max("ingest_date")
    )


def resent_events(raw: Raw) -> DataFrame:
    """event ids that arrived more than once, by the file each copy came from."""
    copies = raw.new_events.groupBy("event_id").count().filter(F.col("count") > 1)
    return (
        raw.new_events.join(copies.select("event_id"), "event_id")
        .groupBy(F.regexp_extract("file", r"[^/]+/[^/]+$", 0).alias("file"))
        .count()
        .orderBy("file")
    )


def exported_twice(raw: Raw) -> DataFrame:
    """order lines exported more than once, and the status each export gave them."""
    times = raw.lines.groupBy("order_id", "line_no").agg(F.count("*").alias("exports"))
    twice = raw.lines.join(times.filter(F.col("exports") > 1), ["order_id", "line_no"])
    return twice.groupBy("export_date", "status").count().orderBy("export_date", "status")


def clock_gap(raw: Raw) -> DataFrame:
    """seconds from the purchase event to the recorded order time, per channel and period."""
    bought = (
        raw.events.filter(F.col("event_type") == "purchase")
        .groupBy("order_id")
        .agg(F.max("event_ts").alias("bought_at"))
    )
    gap = F.col("order_ts_recorded").cast("long") - F.col("bought_at").cast("long")
    return (
        raw.lines.join(bought, "order_id")
        .groupBy("channel", (gap > SLOW_RECORDING_SECONDS).alias("over_30_minutes"))
        .agg(
            F.count("*").alias("lines"),
            F.median(gap).alias("median_seconds"),
            F.min("order_ts_recorded").alias("first"),
            F.max("order_ts_recorded").alias("last"),
        )
        .orderBy("channel", "over_30_minutes")
    )


def pending_status(raw: Raw) -> DataFrame:
    """order status by how many days before the export the order was made."""
    days = F.datediff("exported_at", "order_ts")
    window = F.when(days <= RECENT_ORDER_DAYS, "made in the last 7 days").otherwise("older")
    return raw.lines.groupBy(window.alias("made"), "status").count().orderBy("made", "status")


def correction_list(raw: Raw) -> DataFrame:
    """finance's rows: repeated, pointing at missing lines, and by reason."""
    found = raw.lines.select("order_id", "line_no").distinct().withColumn("found", F.lit(1))
    repeats = raw.corrections.groupBy(*raw.corrections.columns).count()
    return (
        repeats.join(found, ["order_id", "line_no"], "left")
        .groupBy(
            "reason",
            (F.col("count") > 1).alias("repeated"),
            F.col("found").isNotNull().alias("line_exists"),
        )
        .agg(F.sum("count").alias("rows"))
    )


def special_lines(raw: Raw) -> DataFrame:
    """zero-price free gifts and very large quantities (a reseller)."""
    return raw.lines.agg(
        F.count_if(F.col("promo_code") == "FREEGIFT").alias("free_gift_lines"),
        F.count_if(F.col("unit_price_ghs") == 0).alias("zero_price_lines"),
        F.count_if(F.col("quantity") >= BULK_QUANTITY).alias("bulk_lines"),
        F.count_distinct(F.when(F.col("quantity") >= BULK_QUANTITY, F.col("customer_id"))).alias(
            "bulk_customers"
        ),
    )


def quiet_days(raw: Raw) -> DataFrame:
    """days in the history with no events at all."""
    days = raw.events.select(F.to_date("event_ts").alias("day")).distinct()
    every_day = days.agg(F.min("day").alias("first"), F.max("day").alias("last")).select(
        F.explode(F.sequence("first", "last")).alias("day")
    )
    return every_day.join(days, "day", "left_anti").orderBy("day")


def busiest_product(raw: Raw) -> DataFrame:
    """share of events for the most viewed products (one far ahead means uneven work)."""
    total = raw.events.filter(F.col("product_id").isNotNull()).count()
    return (
        raw.events.filter(F.col("product_id").isNotNull())
        .groupBy("product_id")
        .count()
        .orderBy(F.desc("count"))
        .limit(3)
        .withColumn("share_pct", F.round(F.col("count") * 100 / total, 2))
    )


def customer_ids(raw: Raw) -> DataFrame:
    """how each order system writes a customer id: a number before the switch, text after."""
    old = raw.old_orders.select(F.lit("old").alias("system"), F.col("customer_id").cast("string"))
    new = raw.new_orders.select(F.lit("new").alias("system"), "customer_id")
    return (
        old.unionByName(new)
        .groupBy("system")
        .agg(
            F.min("customer_id").alias("lowest"),
            F.max("customer_id").alias("highest"),
            F.count_if(~F.col("customer_id").rlike(r"^C?[0-9]+$")).alias("other_shapes"),
        )
    )


def searches(raw: Raw) -> DataFrame:
    """searches carry no product and no price, by design; other events always have a product."""
    return raw.events.groupBy((F.col("event_type") == "search").alias("is_search")).agg(
        F.count("*").alias("events"),
        F.count_if(F.col("product_id").isNull()).alias("no_product"),
        F.count_if(F.col("price_ghs").isNull()).alias("no_price"),
    )


def product_launches(raw: Raw) -> DataFrame:
    """products launched part way through, and any event seen before its product launched."""
    seen = raw.events.groupBy("product_id").agg(F.min(F.to_date("event_ts")).alias("first_event"))
    history_start = seen.agg(F.min("first_event").alias("history_start"))
    return (
        raw.products.join(seen, "product_id", "left")
        .crossJoin(history_start)
        .agg(
            F.count_if(F.col("launched_on") > F.col("history_start")).alias("launched_later"),
            F.count_if(F.col("first_event") < F.col("launched_on")).alias("events_before_launch"),
        )
    )


def cities(raw: Raw) -> DataFrame:
    """order lines per city before and after the switch (a steady share means a real market)."""
    system = F.when(F.col("export_date") >= NEW_ORDER_EXPORTS_FROM, "new").otherwise("old")
    return (
        raw.lines.withColumn("system", system)
        .groupBy("city")
        .pivot("system", _SYSTEMS)
        .count()
        .orderBy(F.desc("new"))
    )


def promotion_times(raw: Raw) -> DataFrame:
    """promotion start minutes and lengths in hours."""
    hours = (F.unix_timestamp("ends_at_local") - F.unix_timestamp("starts_at_local")) / 3600
    return raw.promotions.groupBy(
        F.minute("starts_at_local").alias("start_minute"), hours.alias("hours")
    ).count()


CHECKS: list[Callable[[Raw], DataFrame]] = [
    event_names,
    price_unit,
    anonymous_shoppers,
    busiest_hours,
    arrival_delay,
    old_folder_month,
    files_per_folder,
    resent_events,
    exported_twice,
    clock_gap,
    pending_status,
    correction_list,
    special_lines,
    quiet_days,
    busiest_product,
    promotion_times,
    customer_ids,
    searches,
    product_launches,
    cities,
]


def main() -> None:
    """run every check and print its result under its own heading."""
    args = options(__doc__ or "")
    spark = get_spark("explore_data")
    raw = read_raw(spark, DataPaths(args.data))
    for number, check in enumerate(CHECKS, start=1):
        print(f"\n{number}. {(check.__doc__ or check.__name__).strip()}")
        check(raw).show(40, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
