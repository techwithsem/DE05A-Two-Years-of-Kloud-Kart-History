"""turning both order systems' exports into one clean order lines table."""

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from kloudkart.rejects import as_rejected, first_failed_rule
from kloudkart.schemas import MONEY
from kloudkart.settings import CLOCK_SHIFT_CHANNEL, CLOCK_SHIFT_FIRST_DAY, CLOCK_SHIFT_LAST_DAY

_SHARED = [
    "order_id",
    "line_no",
    "product_id",
    "quantity",
    "unit_price_ghs",
    "discount_ghs",
    "promo_code",
    "channel",
    "city",
    "status",
    "exported_at",
    "export_date",
]


def unify(old: DataFrame, new: DataFrame) -> DataFrame:
    """join both order systems' lines in one shape, with the clock fixed."""
    # the new system writes customers as text such as c0012345; keep the number
    new_customer = F.regexp_replace(F.col("customer_id"), "^C", "").try_cast("bigint")
    both = old.select(*_SHARED, "customer_id", "order_ts").unionByName(
        new.select(*_SHARED, new_customer.alias("customer_id"), "order_ts")
    )
    # order times carry no timezone; ghana is utc all year, so they are utc times
    in_utc = both.withColumns(
        {name: F.col(name).cast("timestamp") for name in ("order_ts", "exported_at")}
    )
    return _fix_clock(in_utc).withColumn("revenue_ghs", line_revenue(F.col("discount_ghs")))


def line_revenue(discount: Column) -> Column:
    """what a line brings in after its discount."""
    return (F.col("quantity") * F.col("unit_price_ghs") - discount).cast(MONEY)


def with_reason(df: DataFrame) -> DataFrame:
    """add the reason a line cannot be used, or null when it is fine."""
    newest_first = Window.partitionBy("order_id", "line_no").orderBy(F.desc("exported_at"))
    line_value = F.col("quantity") * F.col("unit_price_ghs")
    rules = [
        (F.col("order_id").isNull() | F.col("line_no").isNull(), "missing order key"),
        (F.col("order_ts").isNull(), "missing order time"),
        (F.col("customer_id").isNull(), "customer id is not a number"),
        # a month can be exported twice; the newest export has the settled status
        (F.row_number().over(newest_first) > 1, "replaced by a later export of the same line"),
        (F.col("quantity") <= 0, "quantity is not positive"),
        (F.col("unit_price_ghs") < 0, "negative price"),
        ((F.col("discount_ghs") < 0) | (F.col("discount_ghs") > line_value), "impossible discount"),
    ]
    return df.withColumn("reason", first_failed_rule(rules))


def clean(checked: DataFrame, products: DataFrame) -> DataFrame:
    """usable order lines with the product category added."""
    categories = F.broadcast(products.select("product_id", "category"))
    usable = checked.filter(F.col("reason").isNull()).drop("reason")
    return usable.join(categories, "product_id", "left")


def rejected(checked: DataFrame) -> DataFrame:
    """every order line left out, with its reason."""
    key = F.concat_ws("#", F.col("order_id"), F.col("line_no"))
    return as_rejected(
        checked.filter(F.col("reason").isNotNull()), "order_lines", key, F.col("order_ts")
    )


def _fix_clock(df: DataFrame) -> DataFrame:
    """take back the hour the payment gateway added to app orders for 14 months.

    the recorded time is kept in order_ts_recorded so the fix can always be checked.
    """
    one_hour_earlier = F.col("order_ts") - F.expr("INTERVAL 1 HOUR")
    return df.withColumn("order_ts_recorded", F.col("order_ts")).withColumn(
        "order_ts",
        F.when(_was_shifted(one_hour_earlier), one_hour_earlier).otherwise(F.col("order_ts")),
    )


def _was_shifted(true_time: Column) -> Column:
    """true for the app orders whose recorded time is one hour late."""
    in_period = F.to_date(true_time).between(CLOCK_SHIFT_FIRST_DAY, CLOCK_SHIFT_LAST_DAY)
    return (F.col("channel") == CLOCK_SHIFT_CHANNEL) & in_period
