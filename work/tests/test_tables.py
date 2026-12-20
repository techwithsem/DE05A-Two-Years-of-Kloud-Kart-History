"""tests for creating the iceberg tables and replacing rows in them."""

from collections.abc import Iterator
from datetime import date

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import partitioning

from kloudkart import tables
from kloudkart.settings import EVENTS, NAMESPACE

SALES = f"{NAMESPACE}.test_sales"
OCT, NOV, DEC = date(2025, 10, 1), date(2025, 11, 1), date(2025, 12, 1)


def sales(spark: SparkSession, rows: list[tuple[str, date, int]]) -> DataFrame:
    """sales rows: an id, the month they belong to and an amount."""
    return spark.createDataFrame(rows, "sale_id string, sale_month date, amount int")


def stored(spark: SparkSession, table: str, version: str | None = None) -> list[tuple[str, ...]]:
    """the table's rows (or a named version's rows) as sorted tuples of text."""
    source = f"{table} VERSION AS OF '{version}'" if version else table
    rows = spark.sql(f"SELECT * FROM {source}").collect()
    return sorted(tuple(str(value) for value in row) for row in rows)


def properties(spark: SparkSession, table: str) -> dict[str, str]:
    """the table's settings as a plain dict."""
    rows = spark.sql(f"SHOW TBLPROPERTIES {table}").collect()
    return {row["key"]: row["value"] for row in rows}


def versions(spark: SparkSession, table: str) -> int:
    """how many versions (snapshots) the table holds."""
    return spark.table(f"{table}.snapshots").count()


@pytest.fixture(name="sales_table")
def fixture_sales_table(spark: SparkSession) -> Iterator[str]:
    """an empty sales table partitioned by month, dropped again after the test."""
    tables.ensure_namespace(spark)
    tables.ensure_table(sales(spark, []), SALES, [partitioning.months("sale_month")])
    yield SALES
    spark.sql(f"DROP TABLE IF EXISTS {SALES} PURGE")


def test_a_new_table_gets_the_chosen_file_settings(spark: SparkSession, sales_table: str) -> None:
    """iceberg format 2, zstd files of about 128 mb, rows grouped by partition on write."""
    found = properties(spark, sales_table)
    assert found["format-version"] == "2"
    assert found["write.parquet.compression-codec"] == "zstd"
    assert found["write.target-file-size-bytes"] == str(128 * 1024 * 1024)
    assert found["write.distribution-mode"] == "hash"


def test_events_are_not_regrouped_on_write(spark: SparkSession) -> None:
    """a write already holds one month of events, so they are not shuffled again."""
    tables.ensure_namespace(spark)
    tables.ensure_table(spark.createDataFrame([], "event_id string"), EVENTS)
    try:
        assert properties(spark, EVENTS)["write.distribution-mode"] == "none"
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {EVENTS} PURGE")


def test_an_existing_table_is_left_as_it_is(spark: SparkSession, sales_table: str) -> None:
    """a rebuild must keep a column added to the table since it was created."""
    spark.sql(f"ALTER TABLE {sales_table} ADD COLUMNS (note string)")
    tables.ensure_table(sales(spark, []), sales_table)
    assert spark.table(sales_table).columns == ["sale_id", "sale_month", "amount", "note"]


def test_replacing_a_month_keeps_the_other_months(spark: SparkSession, sales_table: str) -> None:
    """november's rows are swapped in one new version that carries the run id."""
    tables.append_rows(sales(spark, [("a", OCT, 1), ("b", NOV, 2)]), sales_table, "run-1")
    before = versions(spark, sales_table)
    november = (F.col("sale_month") >= NOV) & (F.col("sale_month") < DEC)
    tables.replace_rows(sales(spark, [("c", NOV, 3)]), sales_table, november, "run-2")
    assert stored(spark, sales_table) == [("a", str(OCT), "1"), ("c", str(NOV), "3")]
    assert versions(spark, sales_table) == before + 1
    latest = spark.sql(
        f"SELECT summary['run-id'] AS run_id FROM {sales_table}.snapshots "
        "ORDER BY committed_at DESC LIMIT 1"
    ).first()
    assert latest is not None
    assert latest["run_id"] == "run-2"


def test_columns_are_matched_by_name_and_new_ones_left_empty(
    spark: SparkSession, sales_table: str
) -> None:
    """columns in another order still land right; a column added later is null."""
    spark.sql(f"ALTER TABLE {sales_table} ADD COLUMNS (note string)")
    reordered = sales(spark, [("a", OCT, 1)]).select("amount", "sale_id", "sale_month")
    tables.append_rows(reordered, sales_table, "run-1")
    assert stored(spark, sales_table) == [("a", str(OCT), "1", "None")]


def test_a_column_the_table_lacks_stops_the_write(spark: SparkSession, sales_table: str) -> None:
    """an unknown column is named instead of being dropped without a word."""
    extra = sales(spark, [("a", OCT, 1)]).withColumn("colour", F.lit("red"))
    with pytest.raises(ValueError, match=r"columns \['colour'\] are not in"):
        tables.append_rows(extra, sales_table, "run-1")


def test_a_tag_keeps_an_older_version_readable(spark: SparkSession, sales_table: str) -> None:
    """the tagged version still reads the same after new rows; the tag can then move on."""
    tables.append_rows(sales(spark, [("a", OCT, 1)]), sales_table, "run-1")
    tables.tag_current(spark, sales_table, "before")
    tables.append_rows(sales(spark, [("b", OCT, 2)]), sales_table, "run-2")
    assert stored(spark, sales_table, "before") == [("a", str(OCT), "1")]
    tables.tag_current(spark, sales_table, "before")
    assert len(stored(spark, sales_table, "before")) == 2


def test_the_namespace_can_be_created_again(spark: SparkSession) -> None:
    """every job calls ensure_namespace, so a second call must not fail."""
    tables.ensure_namespace(spark)
    tables.ensure_namespace(spark)
    catalog, name = NAMESPACE.split(".", 1)
    found = {row[0] for row in spark.sql(f"SHOW NAMESPACES IN {catalog}").collect()}
    assert name in found
