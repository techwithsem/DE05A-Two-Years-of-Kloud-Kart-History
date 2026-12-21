"""Move one table back to a known good version: a tag such as full_build, or a version number.

Nothing is deleted: the newer versions stay in the table's history until upkeep removes
them, so a rollback can itself be undone with another rollback.
"""

import argparse
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from kloudkart.session import get_spark
from kloudkart.settings import CURATED_TABLES, NAMESPACE, PROMO_PERFORMANCE

TABLE_NAMES = sorted(table.rsplit(".", 1)[1] for table in (*CURATED_TABLES, PROMO_PERFORMANCE))


def options() -> argparse.Namespace:
    """Read the table and the version to go back to."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--table", required=True, choices=TABLE_NAMES)
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument("--tag", help="a named version, for example full_build")
    target.add_argument("--version", type=int, help="a version number from show_runs.py")
    return parser.parse_args()


def tagged_version(spark: SparkSession, table: str, tag: str) -> int | None:
    """The version number a tag points to, or none when the table has no such tag."""
    row = spark.table(f"{table}.refs").filter(F.col("name") == tag).first()
    return int(row["snapshot_id"]) if row else None


def current_version(spark: SparkSession, table: str) -> int:
    """The version the table shows to readers right now."""
    # The newest line of the table's history is the version readers see
    row = spark.table(f"{table}.history").orderBy(F.desc("made_current_at")).first()
    if row is None:
        message = f"{table} has no versions yet"
        raise LookupError(message)
    return int(row["snapshot_id"])


def main() -> None:
    """Point the table at the chosen version and print where it was before."""
    args = options()
    spark = get_spark("rollback_table")
    table = f"{NAMESPACE}.{args.table}"
    version = args.version if args.tag is None else tagged_version(spark, table, args.tag)
    if version is None:
        spark.stop()
        sys.exit(f"{table} has no tag called {args.tag}; nothing was changed")
    before = current_version(spark, table)
    # The table name comes from a fixed list and the version is a whole number
    spark.sql(
        f"CALL lake.system.set_current_snapshot(table => '{table}', snapshot_id => {version})"
    )
    print(f"{table}: was on version {before}, now on version {current_version(spark, table)}")
    spark.stop()


if __name__ == "__main__":
    main()
