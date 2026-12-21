"""List the data files a stopped run left behind: on disk, but used by no table version.

Nobody reads them, so they are only wasted space. The upkeep job, maintain_tables.py,
deletes them once they are 24 hours old; this job shows them straight away, so a
recovery can be checked.
"""

import os
from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import SparkSession

from kloudkart.session import get_spark
from kloudkart.settings import CURATED_TABLES

# Iceberg's clean-up refuses files younger than this (see maintain_tables.py)
CLEANUP_AFTER_HOURS = 24


def data_folder(spark: SparkSession, table: str) -> Path:
    """The folder that holds the table's data files."""
    rows = spark.sql(f"DESCRIBE TABLE EXTENDED {table}").collect()
    location = next(row["data_type"] for row in rows if row["col_name"] == "Location")
    return Path(location.removeprefix("file:")) / "data"


def leftovers(spark: SparkSession, table: str) -> list[Path]:
    """Data files under the table's folder that no version of the table lists."""
    used = {
        row["file_path"].removeprefix("file:")
        for row in spark.table(f"{table}.all_files").select("file_path").distinct().collect()
    }
    folder = data_folder(spark, table)
    on_disk = [
        Path(root) / name
        for root, _, names in os.walk(folder)
        for name in names
        if name.endswith(".parquet")
    ]
    return sorted(path for path in on_disk if str(path) not in used)


def describe(paths: list[Path]) -> str:
    """How many files, how big, and how old the newest one is."""
    if not paths:
        return "none"
    size_mb = sum(path.stat().st_size for path in paths) / 1_000_000
    newest = max(datetime.fromtimestamp(path.stat().st_mtime, tz=UTC) for path in paths)
    age_hours = (datetime.now(tz=UTC) - newest).total_seconds() / 3600
    when = (
        "now" if age_hours >= CLEANUP_AFTER_HOURS else f"in {CLEANUP_AFTER_HOURS - age_hours:.0f} h"
    )
    return f"{len(paths)} files, {size_mb:.1f} mb, newest {age_hours:.1f} h old, cleanable {when}"


def main() -> None:
    """Print the leftovers of every curated table."""
    spark = get_spark("find_leftovers")
    for table in CURATED_TABLES:
        found = leftovers(spark, table)
        print(f"{table:<26} {describe(found)}", flush=True)
        for path in found[:5]:
            print(f"    {path}")
    spark.stop()


if __name__ == "__main__":
    main()
