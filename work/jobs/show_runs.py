"""Did the last run finish? Shows each table's newest versions and the run that wrote them.

A run that stops part way leaves no new version on the table it was writing:
a table only moves to a new version once every file of that version is written.
"""

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from kloudkart.session import get_spark
from kloudkart.settings import CURATED_TABLES, PROMO_PERFORMANCE, ROW_COUNTS


def options() -> argparse.Namespace:
    """Read how many versions to show for each table."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--last", type=int, default=5, help="newest versions to show per table")
    return parser.parse_args()


def versions(spark: SparkSession, table: str, last: int) -> DataFrame:
    """The newest versions of one table: when, what kind of write, and which run made it."""
    return (
        spark.table(f"{table}.snapshots")
        .select(
            "committed_at",
            F.col("snapshot_id").alias("version"),
            "operation",
            F.col("summary")["run-id"].alias("run_id"),
            F.col("summary")["added-records"].alias("rows_added"),
        )
        .orderBy(F.desc("committed_at"))
        .limit(last)
    )


def finished_runs(spark: SparkSession) -> DataFrame:
    """Runs that reached their last step: the row count check writes its lines at the very end."""
    return (
        spark.table(ROW_COUNTS)
        .groupBy("run_id")
        .agg(F.max("checked_at").alias("finished_at"), F.min("balanced").alias("all_balanced"))
        .orderBy(F.desc("finished_at"))
    )


def main() -> None:
    """Print the version history of every table, then the runs that finished."""
    args = options()
    spark = get_spark("show_runs")
    for table in (*CURATED_TABLES, PROMO_PERFORMANCE):
        if spark.catalog.tableExists(table):
            print(table)
            versions(spark, table, args.last).show(truncate=False)
    if spark.catalog.tableExists(ROW_COUNTS):
        print("runs that finished (a run missing here stopped part way)")
        finished_runs(spark).show(truncate=False)
    else:
        print("no run has finished yet: there is no row count table")
    spark.stop()


if __name__ == "__main__":
    main()
