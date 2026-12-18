"""reading the raw exports, always with a written-down schema."""

from collections.abc import Callable
from datetime import date, timedelta
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DataType, StructType, TimestampNTZType, TimestampType

from kloudkart import schemas
from kloudkart.settings import LATE_ARRIVAL_DAYS, NEW_ORDER_EXPORTS_FROM, DataPaths, Month

OLD_EVENT_GLOB = "year=*/month=*"
NEW_EVENT_GLOB = "ingest_date=*"
ORDER_GLOB = "export_date=*"


def old_events(spark: SparkSession, paths: DataPaths, month: Month | None = None) -> DataFrame:
    """old storefront events; for one month, only the folders that can hold it."""
    schema = schemas.with_folders(schemas.OLD_EVENTS, schemas.OLD_EVENT_FOLDERS)
    if month is None:
        return with_copies(_read_folders(spark, paths.clickstream, OLD_EVENT_GLOB, schema), paths)
    # old folders are filed by month of arrival: a month's events land in it or the next one
    wanted = {*month.first_days, month.next_first_day}
    folders = _read_folders(
        spark, paths.clickstream, OLD_EVENT_GLOB, schema, lambda f: old_folder_date(f) in wanted
    )
    return with_copies(folders.filter(_in_month(month, TimestampNTZType())), paths)


def new_events(spark: SparkSession, paths: DataPaths, month: Month | None = None) -> DataFrame:
    """new storefront events; for one month, only the folders that can hold it."""
    schema = schemas.with_folders(schemas.NEW_EVENTS, schemas.NEW_EVENT_FOLDERS)
    if month is None:
        return with_copies(_read_folders(spark, paths.clickstream, NEW_EVENT_GLOB, schema), paths)
    # new folders are filed by day of arrival, and events arrive up to a week late
    last_folder = month.next_first_day + timedelta(days=LATE_ARRIVAL_DAYS)
    folders = _read_folders(
        spark,
        paths.clickstream,
        NEW_EVENT_GLOB,
        schema,
        lambda f: month.first_day <= folder_date(f) <= last_folder,
    )
    return with_copies(folders.filter(_in_month(month, TimestampType())), paths)


def event_months(paths: DataPaths) -> list[Month]:
    """every month from the first event folder to the last one."""
    root = Path(paths.clickstream)
    firsts = [old_folder_date(f) for f in root.glob(OLD_EVENT_GLOB)]
    firsts += [folder_date(f).replace(day=1) for f in root.glob(NEW_EVENT_GLOB)]
    if not firsts:
        message = f"no event folders under {root}"
        raise FileNotFoundError(message)
    months, month = [], Month(min(firsts))
    while month.first_day <= max(firsts):
        months.append(month)
        month = Month(month.next_first_day)
    return months


def _in_month(month: Month, kind: DataType) -> Column:
    """the month's events, compared on the time as stored in the file.

    the files are roughly in time order, so parquet can skip whole row groups of the
    neighbouring month by their smallest and largest times, without reading them.
    """
    start, end = F.lit(month.start).cast(kind), F.lit(month.end).cast(kind)
    return (F.col("event_ts") >= start) & (F.col("event_ts") < end)


def old_folder_date(folder: Path) -> date:
    """the month an old storefront folder was filed under, as its first day."""
    year = int(folder.parent.name.removeprefix("year="))
    return date(year, int(folder.name.removeprefix("month=")), 1)


def folder_date(folder: Path) -> date:
    """the date in a new storefront or order folder name, such as ingest_date=2025-07-14."""
    return date.fromisoformat(folder.name.split("=", 1)[1])


def old_orders(spark: SparkSession, paths: DataPaths) -> DataFrame:
    """order lines from the old order system's exports."""
    return _orders(
        spark, paths, schemas.OLD_ORDERS, lambda f: folder_date(f) < NEW_ORDER_EXPORTS_FROM
    )


def new_orders(spark: SparkSession, paths: DataPaths) -> DataFrame:
    """order lines from the new order system's exports."""
    return _orders(
        spark, paths, schemas.NEW_ORDERS, lambda f: folder_date(f) >= NEW_ORDER_EXPORTS_FROM
    )


def products(spark: SparkSession, paths: DataPaths) -> DataFrame:
    """the product catalogue."""
    return spark.read.schema(schemas.PRODUCTS).parquet(paths.products)


def promotions(spark: SparkSession, paths: DataPaths) -> DataFrame:
    """marketing's promotion calendar; times are ghana time, which is utc all year."""
    return _csv(spark, paths.promotions, schemas.PROMOTIONS)


def corrections(spark: SparkSession, paths: DataPaths) -> DataFrame:
    """finance's correction list, exactly as finance wrote it."""
    return _csv(spark, paths.corrections, schemas.CORRECTIONS)


def _orders(
    spark: SparkSession, paths: DataPaths, schema: StructType, keep: Callable[[Path], bool]
) -> DataFrame:
    """the order exports one order system wrote, read with that system's schema."""
    full = schemas.with_folders(schema, schemas.ORDER_FOLDERS)
    return with_copies(
        _read_folders(spark, paths.orders, ORDER_GLOB, full, keep), paths, "order_id"
    )


def with_copies(df: DataFrame, paths: DataPaths, id_column: str = "event_id") -> DataFrame:
    """the rows once, or for a load test once per copy, each extra copy with new ids."""
    every = df
    for copy in range(2, paths.copies + 1):
        new_ids = F.concat(F.col(id_column), F.lit(f"~{copy}"))
        every = every.unionByName(df.withColumn(id_column, new_ids))
    return every


def _read_folders(
    spark: SparkSession,
    root: str,
    pattern: str,
    schema: StructType,
    keep: Callable[[Path], bool] = lambda _: True,
) -> DataFrame:
    """read only the wanted folders, so spark lists their files and no others."""
    folders = sorted(str(f) for f in Path(root).glob(pattern) if keep(f))
    if not folders:
        # a month the other storefront did not cover: no folders, so no rows
        return spark.createDataFrame([], schema)
    return spark.read.schema(schema).option("basePath", root).parquet(*folders)


def _csv(spark: SparkSession, path: str, schema: StructType) -> DataFrame:
    """read a csv with a header, failing on any value that does not fit the schema."""
    return (
        spark.read.schema(schema)
        .option("header", value=True)
        .option("mode", "FAILFAST")
        .option("timestampNTZFormat", "yyyy-MM-dd HH:mm")
        .csv(path)
    )
