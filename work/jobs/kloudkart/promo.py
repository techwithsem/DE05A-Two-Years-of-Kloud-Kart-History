"""what each promotion did, compared with the same hours on ordinary days.

every promotion starts and ends on the hour, so all the work is done on small
hourly summaries instead of on the raw events and order lines.
"""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from kloudkart.settings import BASELINE_WEEKS, KEPT_STATUSES, OPEN_HOURS

ALL_CATEGORIES = "ALL"
EVENT_METRICS = ("views", "cart_adds", "purchases")
ORDER_METRICS = ("orders", "revenue_ghs", "discount_ghs")
METRICS = EVENT_METRICS + ORDER_METRICS
_HOUR_KEY = ["hour_start", "category"]


def hourly_activity(events: DataFrame, order_lines: DataFrame) -> DataFrame:
    """views, cart adds, purchases, orders and revenue per hour, per category and overall."""
    event_hours = _per_hour(
        events,
        F.date_trunc("hour", "event_ts"),
        [
            F.count_if(F.col("event_type") == "view").alias("views"),
            F.count_if(F.col("event_type") == "add_to_cart").alias("cart_adds"),
            F.count_if(F.col("event_type") == "purchase").alias("purchases"),
        ],
    )
    kept = order_lines.filter(F.col("status").isin(*KEPT_STATUSES))
    order_hours = _per_hour(
        kept,
        F.date_trunc("hour", "order_ts"),
        [
            F.count_distinct("order_id").alias("orders"),
            F.sum("revenue_ghs").alias("revenue_ghs"),
            F.sum("discount_ghs").alias("discount_ghs"),
        ],
    )
    both = event_hours.join(order_hours, _HOUR_KEY, "full")
    return both.fillna(0, subset=list(METRICS)).withColumn("activity_date", F.to_date("hour_start"))


def performance(hourly: DataFrame, promotions: DataFrame) -> DataFrame:
    """one row per promotion: its numbers, the usual numbers, and the lift."""
    cells = _promotion_hours(promotions)
    usable = _usable_days(hourly, cells)
    compared = cells.join(usable, "activity_date", "left").filter(
        (F.col("weeks_back") == 0) | F.col("usable")
    )
    totals = (
        compared.join(hourly.drop("activity_date"), _HOUR_KEY, "left")
        .fillna(0, subset=list(METRICS))
        .groupBy("promo_code", "weeks_back")
        .agg(*[F.sum(name).alias(name) for name in METRICS])
    )
    during = totals.filter(F.col("weeks_back") == 0).drop("weeks_back")
    usual = (
        totals.filter(F.col("weeks_back") > 0)
        .groupBy("promo_code")
        .agg(
            F.count("*").alias("ordinary_days_used"),
            *[F.round(F.avg(name), 2).alias(f"usual_{name}") for name in METRICS],
        )
    )
    result = promotions.join(during, "promo_code", "left").join(usual, "promo_code", "left")
    return result.select(
        "*",
        *[_lift(name).alias(f"{name}_lift_pct") for name in METRICS],
        (F.col("revenue_ghs") - F.col("usual_revenue_ghs")).alias("extra_revenue_ghs"),
    ).orderBy("starts_at")


def _per_hour(df: DataFrame, hour: Column, sums: list[Column]) -> DataFrame:
    """sum per hour and category, plus an all-categories row for each hour."""
    grouped = (
        df.withColumn("hour_start", hour)
        .rollup("hour_start", "category")
        .agg(*sums, F.grouping("category").alias("is_total"))
    )
    label = F.when(F.col("is_total") == 1, F.lit(ALL_CATEGORIES)).otherwise(
        F.coalesce(F.col("category"), F.lit("no product"))
    )
    return (
        grouped.filter(F.col("hour_start").isNotNull())
        .withColumn("category", label)
        .drop("is_total")
    )


def _promotion_hours(promotions: DataFrame) -> DataFrame:
    """every promotion hour, and the same hour 1 to 4 weeks earlier."""
    one_hour = F.expr("INTERVAL 1 HOUR")
    hours = promotions.select(
        "promo_code",
        "category",
        F.explode(F.sequence("starts_at", F.col("ends_at") - one_hour, one_hour)).alias(
            "promo_hour"
        ),
    )
    weeks = hours.sparkSession.range(BASELINE_WEEKS + 1).withColumnRenamed("id", "weeks_back")
    shifted = F.col("promo_hour") - F.make_interval(weeks=F.col("weeks_back").cast("int"))
    return (
        hours.crossJoin(weeks)
        .withColumn("hour_start", shifted)
        .withColumn("activity_date", F.to_date("hour_start"))
    )


def _usable_days(hourly: DataFrame, cells: DataFrame) -> DataFrame:
    """days fit to compare with: the shop was open and no promotion was running."""
    # the platform switch weekend (12-13 july 2025) had activity in one hour a day; counting
    # it as an ordinary day would drag the usual numbers down and inflate the lift
    open_days = (
        hourly.filter(F.col("category") == ALL_CATEGORIES)
        .groupBy("activity_date")
        .count()
        .filter(F.col("count") >= OPEN_HOURS)
        .select("activity_date")
    )
    promo_days = cells.filter(F.col("weeks_back") == 0).select("activity_date").distinct()
    return open_days.join(promo_days, "activity_date", "left_anti").withColumn(
        "usable", F.lit(col=True)
    )


def _lift(name: str) -> Column:
    """how much higher the promotion was than usual, in percent."""
    usual = F.col(f"usual_{name}")
    return F.round(F.try_divide(F.col(name) - usual, usual) * 100, 1)
