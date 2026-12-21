"""File layout tests: the same events written several ways, then Adwoa's main question on each.

For each layout it prints the files written, their average size and the write time. Then it
asks the question twice and prints both times. The first run also does one-off work: it
reads the new table's metadata and compiles the query. The repeat run shows the time once
that is done. The files were written moments before, so both runs may read them from memory
rather than from disk: neither is a cold read. The files and bytes read come from the first
run. Each test table is dropped with its files right after, because the disk is small.
"""

import json
import time
from dataclasses import dataclass
from datetime import datetime, timedelta
from http.client import HTTPConnection
from typing import Any, cast
from urllib.parse import urlsplit

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import partitioning

from kloudkart.session import get_spark
from kloudkart.settings import EVENTS

TEST_NAMESPACE = "lake.kk_layout"
# Write more days than the question reads, so skipping whole partitions can show.
DAYS_WRITTEN = 120
DAYS_ASKED = 90
# The Spark UI records a query a moment after it returns, so wait up to this long for it.
UI_WAIT_SECONDS = 60.0


@dataclass(frozen=True)
class Layout:
    """One way of writing the same events."""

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
    """Write df as one layout and return the seconds it took."""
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


def adwoas_question(spark: SparkSession, table: str, since: datetime, label: str) -> float:
    """Count views, cart adds and purchases by day and category since a date; return seconds.

    The query carries the label as its description in the Spark UI, so its numbers can be
    found there by label instead of by guessing which query ran last.
    """
    spark.sparkContext.setJobDescription(label)
    try:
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
    finally:
        # Spark removes a label set to None, so the queries after this one carry no label.
        spark.sparkContext.setLocalProperty("spark.job.description", None)


def files_written(spark: SparkSession, table: str) -> tuple[int, float]:
    """Return how many data files the table has and their average size in MB."""
    row = (
        spark.table(f"{table}.files")
        .agg(F.count("*").alias("files"), F.avg("file_size_in_bytes").alias("size"))
        .first()
    )
    if row is None:
        return 0, 0.0
    return int(row["files"]), (row["size"] or 0) / 1_000_000


def scan_numbers(spark: SparkSession, label: str) -> dict[str, str]:
    """Return the file numbers Iceberg reported for the query with this label."""
    return {
        metric["name"]: metric["value"]
        for node in finished_query(spark, label)["nodes"]
        if node["nodeName"].startswith("BatchScan")
        for metric in node["metrics"]
        if "file" in metric["name"]
    }


def finished_query(spark: SparkSession, label: str) -> dict[str, Any]:
    """Return the query with this label from the Spark UI, once it shows as completed.

    The UI records a query a moment after it returns, so this waits for it. Only the
    labelled query counts: the newest query in the UI may be another one.
    """
    deadline = time.monotonic() + UI_WAIT_SECONDS
    while time.monotonic() < deadline:
        for query in ui_queries(spark):
            if query["description"] == label and query["status"] == "COMPLETED":
                return query
        time.sleep(0.5)
    message = f"the Spark UI shows no completed query labelled {label!r}"
    raise RuntimeError(message)


def ui_queries(spark: SparkSession) -> list[dict[str, Any]]:
    """Get every query of this run, with its plan and numbers, from the Spark UI's JSON API.

    The UI runs in this same container.
    """
    address = urlsplit(spark.sparkContext.uiWebUrl or "")
    path = f"/api/v1/applications/{spark.sparkContext.applicationId}/sql?details=true&length=1000"
    connection = HTTPConnection(address.hostname or "localhost", address.port, timeout=30)
    try:
        connection.request("GET", path)
        return cast("list[dict[str, Any]]", json.loads(connection.getresponse().read()))
    finally:
        connection.close()


def try_layout(spark: SparkSession, layout: Layout, source: DataFrame, since: datetime) -> str:
    """Write one layout, ask the question twice, drop the table, and describe what happened."""
    table = f"{TEST_NAMESPACE}.{layout.name}"
    spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    write_seconds = write(source, layout, table)
    files, size_mb = files_written(spark, table)
    first_label = f"layout test {layout.name}: question, first run"
    first_seconds = adwoas_question(spark, table, since, first_label)
    repeat_label = f"layout test {layout.name}: question, repeat run"
    repeat_seconds = adwoas_question(spark, table, since, repeat_label)
    scan = scan_numbers(spark, first_label)
    spark.sql(f"DROP TABLE {table} PURGE")
    return (
        f"{layout.name:<20} {files:>5} files {size_mb:8.1f} MB average | "
        f"write {write_seconds:6.1f} s | question {first_seconds:5.1f} s first run, "
        f"{repeat_seconds:5.1f} s repeat run | first run read {scan}"
    )


def main() -> None:
    """Try every layout and print one line for each."""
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
        print(try_layout(spark, layout, source, since), flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
