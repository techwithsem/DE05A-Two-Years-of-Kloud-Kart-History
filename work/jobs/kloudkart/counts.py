"""Proving every raw row is accounted for: raw = clean + rejected, per source and month."""

from functools import reduce

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from kloudkart import corrections, events, orders, sources
from kloudkart.settings import (
    EVENTS,
    HISTORY_READ_TASKS,
    ORDER_LINES,
    REJECTED_ROWS,
    DataPaths,
    Month,
)

_KINDS = ["raw_rows", "clean_rows", "rejected_rows"]
# The type hints of pivot() take mixed values, so give it a list typed that way
_PIVOT_VALUES: list[bool | float | int | str] = list(_KINDS)


class CountsDoNotAddUpError(RuntimeError):
    """Some raw rows are neither in a clean table nor in the rejected rows."""


def row_counts(spark: SparkSession, paths: DataPaths, month: Month | None = None) -> DataFrame:
    """Raw, clean and rejected row counts per source and month, and whether they add up.

    For one month, only that month's raw folders and table rows are read.
    """
    raw_events = (
        events.unify_old(sources.old_events(spark, paths, month))
        .unionByName(events.unify_new(sources.new_events(spark, paths, month)))
        .coalesce(HISTORY_READ_TASKS)
    )
    raw_orders = orders.unify(sources.old_orders(spark, paths), sources.new_orders(spark, paths))
    clean_events = spark.table(EVENTS).filter(_within(month, "event_ts"))
    clean_lines = spark.table(ORDER_LINES).filter(_within(month, "order_ts"))
    parts = [
        _count(raw_events, "events", "raw_rows", F.col("event_ts")),
        _count(clean_events, "events", "clean_rows", F.col("event_ts")),
        _count(
            raw_orders.filter(_within(month, "order_ts")),
            "order_lines",
            "raw_rows",
            F.col("order_ts"),
        ),
        _count(clean_lines, "order_lines", "clean_rows", F.col("order_ts")),
        _rejected_counts(spark),
        *_correction_counts(spark, paths),
    ]
    combined = reduce(DataFrame.unionByName, parts)
    if month is not None:
        combined = combined.filter(
            (F.col("source") == "corrections") | (F.col("record_month") == month.first_day)
        )
    table = combined.groupBy("source", "record_month").pivot("kind", _PIVOT_VALUES).sum("rows")
    table = table.fillna(0, subset=_KINDS)
    balanced = F.col("raw_rows") == F.col("clean_rows") + F.col("rejected_rows")
    return table.withColumn("balanced", balanced).orderBy("source", "record_month")


def fail_if_unbalanced(counts: DataFrame) -> None:
    """Stop with the exact sources and months that do not add up."""
    broken = counts.filter(~F.col("balanced")).collect()
    if broken:
        lines = [
            f"{row.source} {row.record_month}: raw {row.raw_rows} != "
            f"clean {row.clean_rows} + rejected {row.rejected_rows}"
            for row in broken
        ]
        raise CountsDoNotAddUpError("row counts do not add up:\n" + "\n".join(lines))


def _within(month: Month | None, column: str) -> Column:
    """Every row, or only one month's rows."""
    if month is None:
        return F.lit(col=True)
    return (F.col(column) >= month.start) & (F.col(column) < month.end)


def _count(df: DataFrame, source: str, kind: str, when: Column) -> DataFrame:
    """Row count per month for one source and one kind of count."""
    month = F.to_date(F.date_trunc("month", when)).alias("record_month")
    return (
        df.groupBy(month)
        .count()
        .select(
            F.lit(source).alias("source"),
            "record_month",
            F.lit(kind).alias("kind"),
            F.col("count").alias("rows"),
        )
    )


def _rejected_counts(spark: SparkSession) -> DataFrame:
    """Rejected row counts per source and month."""
    return (
        spark.table(REJECTED_ROWS)
        .groupBy("source", "record_month")
        .count()
        .select(
            "source",
            "record_month",
            F.lit("rejected_rows").alias("kind"),
            F.col("count").alias("rows"),
        )
    )


def _correction_counts(spark: SparkSession, paths: DataPaths) -> list[DataFrame]:
    """Corrections in the list, and those whose line now carries the corrected discount."""
    raw = sources.corrections(spark, paths)
    lines = spark.table(ORDER_LINES)
    usable = corrections.usable(corrections.with_reason(raw, lines))
    applied = usable.join(lines, ["order_id", "line_no"]).filter(
        F.col("discount_ghs") == F.col("correct_discount_ghs")
    )
    return [_count_all(raw, "raw_rows"), _count_all(applied, "clean_rows")]


def _count_all(df: DataFrame, kind: str) -> DataFrame:
    """One count for the whole correction list, which has no month."""
    return (
        df.groupBy()
        .count()
        .select(
            F.lit("corrections").alias("source"),
            F.lit(None).cast("date").alias("record_month"),
            F.lit(kind).alias("kind"),
            F.col("count").alias("rows"),
        )
    )
