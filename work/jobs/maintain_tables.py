"""table upkeep: merge small files, drop old versions, delete files nothing uses.

prints file and version counts before and after, so the effect is visible.
"""

import argparse
from datetime import UTC, datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from kloudkart.session import get_spark
from kloudkart.settings import CURATED_TABLES

# a running job's new files look unused until it commits; never delete anything that young.
# iceberg's remove_orphan_files procedure refuses anything under 24 hours itself.
SAFE_ORPHAN_MINUTES = 24 * 60


def options() -> argparse.Namespace:
    """read the options of this job."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--keep-versions", type=int, default=5, help="newest versions to keep")
    parser.add_argument(
        "--orphan-minutes",
        type=int,
        default=SAFE_ORPHAN_MINUTES,
        help=f"only delete unused files older than this (at least {SAFE_ORPHAN_MINUTES})",
    )
    args = parser.parse_args()
    if args.orphan_minutes < SAFE_ORPHAN_MINUTES:
        parser.error(f"--orphan-minutes must be at least {SAFE_ORPHAN_MINUTES}")
    return args


def table_state(spark: SparkSession, table: str) -> str:
    """data files, their average size, and how many versions the table keeps."""
    files = spark.table(f"{table}.files").agg(
        F.count("*").alias("n"), F.avg("file_size_in_bytes").alias("size")
    )
    row = files.first()
    versions = spark.table(f"{table}.snapshots").count()
    size_mb = (row["size"] or 0) / 1_000_000 if row else 0
    count = row["n"] if row else 0
    return f"{count} files, {size_mb:.1f} mb average, {versions} versions"


def upkeep(spark: SparkSession, table: str, args: argparse.Namespace) -> None:
    """run the three procedures on one table."""
    # the procedures need the full name (lake.kk.events): without it, kk is read as a catalog
    now = datetime.now(tz=UTC)
    orphan_limit = now - timedelta(minutes=args.orphan_minutes)
    spark.sql(f"CALL lake.system.rewrite_data_files(table => '{table}')")
    spark.sql(
        f"CALL lake.system.expire_snapshots(table => '{table}', "
        f"older_than => TIMESTAMP '{now:%Y-%m-%d %H:%M:%S}', retain_last => {args.keep_versions})"
    )
    spark.sql(
        f"CALL lake.system.remove_orphan_files(table => '{table}', "
        f"older_than => TIMESTAMP '{orphan_limit:%Y-%m-%d %H:%M:%S}')"
    )


def main() -> None:
    """tidy every curated table and show the state before and after."""
    args = options()
    spark = get_spark("maintain_tables")
    for table in CURATED_TABLES:
        before = table_state(spark, table)
        upkeep(spark, table, args)
        print(f"{table}\n  before: {before}\n  after:  {table_state(spark, table)}")
    spark.stop()


if __name__ == "__main__":
    main()
