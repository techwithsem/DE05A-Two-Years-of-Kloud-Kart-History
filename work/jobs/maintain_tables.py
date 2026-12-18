"""table upkeep: merge small files, drop old versions, delete files nothing uses.

prints what each step changed, and file and version counts before and after.

events and order lines were moved from monthly to daily partitions (the mid-lab change).
compaction writes into the newest layout unless told otherwise, which would turn two
years of monthly files into thousands of tiny daily ones. so only the most recent
months, the ones adwoa reads day by day, are merged into daily files; older history is
merged back into the original monthly layout.
"""

import argparse
from datetime import UTC, datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from kloudkart.session import get_spark
from kloudkart.settings import CURATED_TABLES, EVENTS, ORDER_LINES

# the tables with daily partitions for recent data, and the time column they use
DAILY_TABLES = {EVENTS: "event_ts", ORDER_LINES: "order_ts"}
# adwoa reads the last 90 days by day; whole months from before that stay monthly
RECENT_DAYS = 90
# every table was created with monthly partitions (or none), its first layout
FIRST_LAYOUT = "0"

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


def recent_start(spark: SparkSession, table: str, column: str) -> datetime | None:
    """the first day of the month that holds the table's last 90 days, or none if empty."""
    latest = spark.table(table).agg(F.max(column)).first()
    if latest is None or latest[0] is None:
        return None
    start = latest[0] - timedelta(days=RECENT_DAYS)
    return datetime(start.year, start.month, 1)  # noqa: DTZ001 - spark times are utc


def compact(spark: SparkSession, table: str) -> list[str]:
    """merge small files; for daily tables, keep older months in the monthly layout."""
    # the procedures need the full name (lake.kk.events): without it, kk is read as a catalog
    calls = [f"table => '{table}'"]
    column = DAILY_TABLES.get(table)
    start = recent_start(spark, table, column) if column else None
    if column and start:
        since = f"TIMESTAMP '{start:%Y-%m-%d %H:%M:%S}'"
        calls = [
            f"table => '{table}', where => \"{column} >= {since}\"",
            (
                f"table => '{table}', where => \"{column} < {since}\", "
                f"options => map('output-spec-id', '{FIRST_LAYOUT}')"
            ),
        ]
    results = []
    for call in calls:
        row = spark.sql(f"CALL lake.system.rewrite_data_files({call})").first()
        if row:
            results.append(
                f"merged {row['rewritten_data_files_count']} files into "
                f"{row['added_data_files_count']}"
            )
    return results


def upkeep(spark: SparkSession, table: str, args: argparse.Namespace) -> list[str]:
    """run the three procedures on one table and say what each one did."""
    now = datetime.now(tz=UTC)
    orphan_limit = now - timedelta(minutes=args.orphan_minutes)
    done = compact(spark, table)
    expired = spark.sql(
        f"CALL lake.system.expire_snapshots(table => '{table}', "
        f"older_than => TIMESTAMP '{now:%Y-%m-%d %H:%M:%S}', retain_last => {args.keep_versions})"
    ).first()
    if expired:
        done.append(f"expired versions freed {expired['deleted_data_files_count']} data files")
    orphans = spark.sql(
        f"CALL lake.system.remove_orphan_files(table => '{table}', "
        f"older_than => TIMESTAMP '{orphan_limit:%Y-%m-%d %H:%M:%S}')"
    ).count()
    done.append(f"deleted {orphans} unused files older than {args.orphan_minutes // 60} hours")
    return done


def main() -> None:
    """tidy every curated table and show the state before and after."""
    args = options()
    spark = get_spark("maintain_tables")
    for table in CURATED_TABLES:
        before = table_state(spark, table)
        done = upkeep(spark, table, args)
        print(f"{table}\n  before: {before}", flush=True)
        for line in done:
            print(f"  {line}")
        print(f"  after:  {table_state(spark, table)}", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
