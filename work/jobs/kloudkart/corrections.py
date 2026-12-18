"""applying finance's correction list to the clean order lines."""

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from kloudkart.orders import line_revenue
from kloudkart.rejects import as_rejected, first_failed_rule
from kloudkart.settings import ORDER_LINES

BEFORE_TAG = "before_corrections"
AFTER_TAG = "after_corrections"
_KEY = ["order_id", "line_no"]


def with_reason(raw: DataFrame, lines: DataFrame) -> DataFrame:
    """check each correction against the order lines and add why it cannot be used."""
    targets = lines.select(*_KEY, "quantity", "unit_price_ghs").withColumn("found", F.lit(1))
    joined = raw.join(targets, _KEY, "left")
    same_row = Window.partitionBy(*raw.columns).orderBy("raised_on")
    same_line = Window.partitionBy(*_KEY)
    amounts = F.size(F.collect_set("correct_discount_ghs").over(same_line))
    line_value = F.col("quantity") * F.col("unit_price_ghs")
    rules = [
        # finance pasted some rows twice; the second copy changes nothing
        (F.row_number().over(same_row) > 1, "repeated row in the correction list"),
        (amounts > 1, "conflicting amounts for the same line"),
        (F.col("found").isNull(), "order line not found"),
        (
            (F.col("correct_discount_ghs") < 0) | (F.col("correct_discount_ghs") > line_value),
            "impossible discount",
        ),
    ]
    return joined.withColumn("reason_left_out", first_failed_rule(rules))


def usable(checked: DataFrame) -> DataFrame:
    """the corrections to apply, each with the line's new revenue worked out."""
    return checked.filter(F.col("reason_left_out").isNull()).select(
        *_KEY,
        "correct_discount_ghs",
        F.col("reason").alias("correction_reason"),
        line_revenue(F.col("correct_discount_ghs")).alias("new_revenue_ghs"),
    )


def rejected(checked: DataFrame) -> DataFrame:
    """the corrections left out, with why."""
    left_out = checked.filter(F.col("reason_left_out").isNotNull()).withColumn(
        "reason", F.col("reason_left_out")
    )
    key = F.concat_ws("#", F.col("order_id"), F.col("line_no"))
    # the correction list is one list, not monthly data, so it has no month
    return as_rejected(left_out, "corrections", key, F.lit(None).cast("timestamp"))


def apply(spark: SparkSession, corrections: DataFrame) -> None:
    """merge the corrections into the order lines; running it twice changes nothing more."""
    # the list was worked out by reading the order lines; spark cannot merge into a table
    # it is still reading, so take a standalone copy first (the list is small)
    standalone = spark.createDataFrame(corrections.collect(), corrections.schema)
    standalone.createOrReplaceTempView("usable_corrections")
    changes = [
        "t.discount_ghs = s.correct_discount_ghs",
        "t.revenue_ghs = s.new_revenue_ghs",
    ]
    # finance's reason is stored once the table has the column (the mid-lab change)
    if "correction_reason" in spark.table(ORDER_LINES).columns:
        changes.append("t.correction_reason = s.correction_reason")
    # only the fixed table name and the fixed column list above go into the text
    statement = " ".join(
        [
            f"MERGE INTO {ORDER_LINES} t USING usable_corrections s",
            "ON t.order_id = s.order_id AND t.line_no = s.line_no",
            "WHEN MATCHED THEN UPDATE SET",
            ", ".join(changes),
        ]
    )
    spark.sql(statement)


def effect(spark: SparkSession) -> DataFrame:
    """per promotion, what the corrections changed, read by time travel from the two tags."""
    before = spark.read.option("versionAsOf", BEFORE_TAG).table(ORDER_LINES)
    after = spark.read.option("versionAsOf", AFTER_TAG).table(ORDER_LINES)
    changed = (
        before.alias("b")
        .join(after.alias("a"), _KEY)
        .filter(F.col("b.discount_ghs") != F.col("a.discount_ghs"))
    )
    return (
        changed.groupBy(F.col("a.promo_code").alias("promo_code"))
        .agg(
            F.count("*").alias("lines_corrected"),
            F.sum("b.discount_ghs").alias("discount_before_ghs"),
            F.sum("a.discount_ghs").alias("discount_after_ghs"),
            F.sum("b.revenue_ghs").alias("revenue_before_ghs"),
            F.sum("a.revenue_ghs").alias("revenue_after_ghs"),
        )
        .orderBy("promo_code")
    )
