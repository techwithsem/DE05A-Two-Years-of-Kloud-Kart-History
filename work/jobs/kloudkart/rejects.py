"""one shape for every row that does not make it into a clean table."""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


def first_failed_rule(rules: list[tuple[Column, str]]) -> Column:
    """the reason of the first rule a row breaks, or null when it breaks none."""
    reason = F.lit(None).cast("string")
    for broken, message in reversed(rules):
        reason = F.when(broken, F.lit(message)).otherwise(reason)
    return reason


def as_rejected(df: DataFrame, source: str, key: Column, when: Column) -> DataFrame:
    """turn removed rows into rejected-row records; df must carry a reason column."""
    return df.select(
        F.lit(source).alias("source"),
        F.col("reason"),
        key.cast("string").alias("record_key"),
        F.to_date(F.date_trunc("month", when)).alias("record_month"),
    )
