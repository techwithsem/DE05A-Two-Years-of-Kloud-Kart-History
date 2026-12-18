"""the mid-lab change request, made on the existing tables without rebuilding history.

1. finance wants every corrected line to say why: a new correction_reason column.
2. adwoa now mostly asks about the last 90 days by day and category: new data is
   partitioned by day and sorted by category. old files keep their monthly layout.
both are changes to the table description only; no data file is rewritten.
"""

from pyspark.sql import SparkSession

from kloudkart.cli import options
from kloudkart.pipeline import Run, refresh_after_corrections
from kloudkart.session import get_spark
from kloudkart.settings import EVENTS, ORDER_LINES, DataPaths

_DAY_LAYOUT = {EVENTS: "event_ts", ORDER_LINES: "order_ts"}


def add_correction_reason(spark: SparkSession) -> None:
    """add the reason column once; old rows read it as null, which is right: never corrected."""
    if "correction_reason" in spark.table(ORDER_LINES).columns:
        print("correction_reason is already there")
        return
    spark.sql(
        f"ALTER TABLE {ORDER_LINES} ADD COLUMNS "
        "(correction_reason string COMMENT 'why finance corrected this line')"
    )


def partition_by_day(spark: SparkSession, table: str, column: str) -> None:
    """switch new writes from monthly to daily partitions, sorted by category."""
    layout = spark.sql(f"SHOW CREATE TABLE {table}").first()
    if layout is not None and f"days({column})" in layout[0]:
        print(f"{table} is already partitioned by day")
        return
    spark.sql(f"ALTER TABLE {table} REPLACE PARTITION FIELD {column}_month WITH days({column})")
    spark.sql(f"ALTER TABLE {table} WRITE ORDERED BY category, {column}")


def group_writes_by_day(spark: SparkSession, table: str) -> None:
    """send each day to one writer task, then sort within it by category.

    write ordered by switches the table to range distribution, which first samples
    the whole month to find split points. hash by day needs no sample and still gives
    one sorted file per day.
    """
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('write.distribution-mode' = 'hash')")


def main() -> None:
    """make both changes, then fill finance's reasons by re-applying the corrections."""
    args = options(__doc__ or "")
    spark = get_spark("evolve_tables")
    add_correction_reason(spark)
    for table, column in _DAY_LAYOUT.items():
        partition_by_day(spark, table, column)
        group_writes_by_day(spark, table)
    refresh_after_corrections(Run(spark, DataPaths(args.data)))
    spark.stop()


if __name__ == "__main__":
    main()
