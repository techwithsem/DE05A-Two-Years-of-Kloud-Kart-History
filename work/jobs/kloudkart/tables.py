"""creating the iceberg tables and replacing rows in them safely."""

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from kloudkart.settings import EVENTS, NAMESPACE

# zstd files of about 128 mb: chosen from the file layout tests (docs/runtime_report.md)
TABLE_PROPERTIES = {
    "format-version": "2",
    "write.parquet.compression-codec": "zstd",
    "write.target-file-size-bytes": str(128 * 1024 * 1024),
    "write.distribution-mode": "hash",
}

# events are written one month at a time, so the rows of a write already share one
# partition. hash would shuffle them again only to send the whole month to a single
# writer task (measured: one task of 21 s per month, 3 cores idle, 214 mb more shuffle).
TABLE_OVERRIDES = {EVENTS: {"write.distribution-mode": "none"}}


def ensure_namespace(spark: SparkSession) -> None:
    """create the lake.kk namespace the first time."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")


def ensure_table(df: DataFrame, table: str, partition: list[Column] | None = None) -> None:
    """create an empty table shaped like df, only if it does not exist yet.

    later changes to the table (new columns, new partition fields) are kept,
    because a rebuild only replaces rows and never recreates the table.
    """
    if df.sparkSession.catalog.tableExists(table):
        return
    writer = df.limit(0).writeTo(table).using("iceberg")
    for key, value in (TABLE_PROPERTIES | TABLE_OVERRIDES.get(table, {})).items():
        writer = writer.tableProperty(key, value)
    if partition:
        writer = writer.partitionedBy(*partition)
    writer.create()


def replace_rows(df: DataFrame, table: str, which: Column, run_id: str) -> None:
    """swap the rows matching `which` for df in one atomic commit.

    readers see either the old rows or the new rows, never a half-written mix.
    """
    aligned = _align_to_table(df, table)
    aligned.writeTo(table).option("snapshot-property.run-id", run_id).overwrite(which)


def append_rows(df: DataFrame, table: str, run_id: str) -> None:
    """add df's rows to the table, keeping what is already there."""
    _align_to_table(df, table).writeTo(table).option("snapshot-property.run-id", run_id).append()


def tag_current(spark: SparkSession, table: str, tag: str) -> None:
    """give the table's current version a name that survives snapshot expiry."""
    spark.sql(f"ALTER TABLE {table} CREATE OR REPLACE TAG `{tag}`")


def _align_to_table(df: DataFrame, table: str) -> DataFrame:
    """order df's columns like the table, filling columns added later with nulls."""
    target = df.sparkSession.table(table).schema
    unknown = set(df.columns) - set(target.fieldNames())
    if unknown:
        message = f"columns {sorted(unknown)} are not in {table}. add them to the table first."
        raise ValueError(message)
    return df.select(
        [
            F.col(field.name)
            if field.name in df.columns
            else F.lit(None).cast(field.dataType).alias(field.name)
            for field in target
        ]
    )
