"""Prove a reprocessed month holds exactly the rows the full rebuild made."""

import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from kloudkart.cli import options
from kloudkart.pipeline import FULL_BUILD_TAG
from kloudkart.session import get_spark
from kloudkart.settings import EVENTS, HOURLY_ACTIVITY, ORDER_LINES, Month

_TIME_COLUMN = {EVENTS: "event_ts", ORDER_LINES: "order_ts", HOURLY_ACTIVITY: "hour_start"}


def month_rows(df: DataFrame, column: str, month: Month) -> DataFrame:
    """The rows of one month."""
    return df.filter((F.col(column) >= month.start) & (F.col(column) < month.end))


def differences(spark: SparkSession, table: str, month: Month) -> tuple[int, int]:
    """Rows only in the current table, and rows only in the full-build version."""
    column = _TIME_COLUMN[table]
    now = month_rows(spark.table(table), column, month)
    then = month_rows(spark.read.option("versionAsOf", FULL_BUILD_TAG).table(table), column, month)
    # Columns added after the full build (the mid-lab change) are left out of the comparison
    shared = [name for name in then.columns if name in now.columns]
    now, then = now.select(shared), then.select(shared)
    return now.exceptAll(then).count(), then.exceptAll(now).count()


def main() -> None:
    """Compare each table's month with the full build; exit with an error on any difference."""
    args = options(__doc__ or "", month=True)
    spark = get_spark("compare_month")
    all_same = True
    for table in _TIME_COLUMN:
        extra, missing = differences(spark, table, args.month)
        print(f"{table:<24} {args.month}: {extra} extra rows, {missing} missing rows")
        all_same = all_same and extra == 0 and missing == 0
    spark.stop()
    if not all_same:
        sys.exit("the reprocessed month differs from the full rebuild")
    print("the reprocessed month matches the full rebuild row for row")


if __name__ == "__main__":
    main()
