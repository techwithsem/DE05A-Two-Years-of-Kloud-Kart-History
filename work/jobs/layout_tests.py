"""file layout tests: the same events written several ways, then adwoa's main question on each.

for each layout it prints the files written, their average size, the write time, the query
time, and how many files and bytes the query read. each test table is dropped with its
files right after, because the disk on this machine is small.
"""

import json
import time
from dataclasses import dataclass
from datetime import datetime, timedelta
from http.client import HTTPConnection
from typing import Any
from urllib.parse import urlsplit

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import partitioning

from kloudkart.session import get_spark
from kloudkart.settings import EVENTS

TEST_NAMESPACE = "lake.kk_layout"
# write more days than the question reads, so skipping whole partitions can show
DAYS_WRITTEN = 120
DAYS_ASKED = 90


@dataclass(frozen=True)
class Layout:
    """one way of writing the same events."""

    name: str
    codec: str
    partition: str
    writers: int


LAYOUTS = [
    Layout("many_small_files", "zstd", "none", 400),
    Layout("zstd_large_files", "zstd", "none", 2),
    Layout("snappy_large_files", "snappy", "none", 2),
    Layout("gzip_large_files", "gzip", "none", 2),
    Layout("zstd_by_month", "zstd", "month", 2),
    Layout("zstd_by_day", "zstd", "day", 2),
]


def write(df: DataFrame, layout: Layout, table: str) -> float:
    """write df as one layout and return the seconds it took."""
    writer = (
        df.repartition(layout.writers)
        .writeTo(table)
        .using("iceberg")
        .tableProperty("write.parquet.compression-codec", layout.codec)
        .tableProperty("write.distribution-mode", "hash")
    )
    if layout.partition == "month":
        writer = writer.partitionedBy(partitioning.months("event_ts"))
    elif layout.partition == "day":
        writer = writer.partitionedBy(partitioning.days("event_ts"))
    started = time.perf_counter()
    writer.create()
    return time.perf_counter() - started


def adwoas_question(spark: SparkSession, table: str, since: datetime) -> float:
    """views, cart adds and purchases by day and category since a date; returns seconds."""
    started = time.perf_counter()
    (
        spark.table(table)
        .filter(F.col("event_ts") >= since)
        .groupBy(F.to_date("event_ts").alias("day"), "category")
        .agg(
            F.count_if(F.col("event_type") == "view").alias("views"),
            F.count_if(F.col("event_type") == "add_to_cart").alias("cart_adds"),
            F.count_if(F.col("event_type") == "purchase").alias("purchases"),
        )
        .collect()
    )
    return time.perf_counter() - started


def files_written(spark: SparkSession, table: str) -> tuple[int, float]:
    """how many data files the table has and their average size in mb."""
    row = (
        spark.table(f"{table}.files")
        .agg(F.count("*").alias("files"), F.avg("file_size_in_bytes").alias("size"))
        .first()
    )
    if row is None:
        return 0, 0.0
    return int(row["files"]), (row["size"] or 0) / 1_000_000


def last_scan(spark: SparkSession) -> dict[str, str]:
    """the file metrics iceberg reported for the newest query, read from the spark ui."""
    app = spark.sparkContext.applicationId
    runs = _ui_json(spark, f"/api/v1/applications/{app}/sql?details=true&offset=0&length=1000")
    newest = max(runs, key=lambda run: run["id"])
    return {
        metric["name"]: metric["value"]
        for node in newest["nodes"]
        if node["nodeName"].startswith("BatchScan")
        for metric in node["metrics"]
        if "file" in metric["name"]
    }


def _ui_json(spark: SparkSession, path: str) -> Any:  # noqa: ANN401
    """get one page of the spark ui's json api (the ui runs in this same container)."""
    address = urlsplit(spark.sparkContext.uiWebUrl or "")
    connection = HTTPConnection(address.hostname or "localhost", address.port, timeout=30)
    try:
        connection.request("GET", path)
        return json.loads(connection.getresponse().read())
    finally:
        connection.close()


def main() -> None:
    """write every layout, ask the question on each, print one line each, then clean up."""
    spark = get_spark("layout_tests")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {TEST_NAMESPACE}")
    last = spark.table(EVENTS).agg(F.max("event_ts")).first()
    if last is None or last[0] is None:
        message = f"{EVENTS} is empty; run build_history.py first"
        raise RuntimeError(message)
    end: datetime = last[0]
    source = spark.table(EVENTS).filter(F.col("event_ts") > end - timedelta(days=DAYS_WRITTEN))
    since = end - timedelta(days=DAYS_ASKED)
    for layout in LAYOUTS:
        table = f"{TEST_NAMESPACE}.{layout.name}"
        spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
        write_seconds = write(source, layout, table)
        files, size_mb = files_written(spark, table)
        adwoas_question(spark, table, since)  # first run warms the file listing cache
        query_seconds = adwoas_question(spark, table, since)
        print(
            f"{layout.name:<20} {files:>5} files {size_mb:8.1f} mb average | "
            f"write {write_seconds:6.1f} s | question {query_seconds:5.1f} s | {last_scan(spark)}",
            flush=True,
        )
        spark.sql(f"DROP TABLE {table} PURGE")
    spark.stop()


if __name__ == "__main__":
    main()
