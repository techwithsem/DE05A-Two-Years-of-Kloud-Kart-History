"""the written-down schema of every raw source, so nothing is ever guessed."""

from pyspark.sql.types import (
    DataType,
    DateType,
    DecimalType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
)

MONEY = DecimalType(12, 2)


def _fields(*pairs: tuple[str, DataType]) -> list[StructField]:
    """turn (name, type) pairs into nullable spark fields."""
    return [StructField(name, kind, nullable=True) for name, kind in pairs]


_EVENT_START = (
    ("event_id", StringType()),
    ("session_id", StringType()),
    ("customer_id", LongType()),
    ("product_id", IntegerType()),
    ("event_type", StringType()),
)
_EVENT_END = (
    ("device", StringType()),
    ("city", StringType()),
    ("referrer", StringType()),
    ("order_id", StringType()),
)

# old storefront: time with no timezone, price in cedis, filed by month of arrival
OLD_EVENTS = StructType(
    _fields(
        *_EVENT_START,
        ("event_ts", TimestampNTZType()),
        ("price_ghs", DoubleType()),
        *_EVENT_END,
    )
)

# new storefront: time in utc, price in pesewas, an app version, filed by day of arrival
NEW_EVENTS = StructType(
    _fields(
        *_EVENT_START,
        ("event_ts", TimestampType()),
        ("price_pesewas", LongType()),
        *_EVENT_END,
        ("app_version", StringType()),
    )
)

_ORDER_START = (("order_id", StringType()), ("line_no", IntegerType()))
_ORDER_END = (
    ("product_id", IntegerType()),
    ("quantity", IntegerType()),
    ("unit_price_ghs", MONEY),
    ("discount_ghs", MONEY),
    ("promo_code", StringType()),
    ("order_ts", TimestampNTZType()),
    ("channel", StringType()),
    ("city", StringType()),
    ("status", StringType()),
    ("exported_at", TimestampNTZType()),
)

# old order system: customer_id is a number
OLD_ORDERS = StructType(_fields(*_ORDER_START, ("customer_id", LongType()), *_ORDER_END))

# new order system: customer_id is text such as c0012345
NEW_ORDERS = StructType(_fields(*_ORDER_START, ("customer_id", StringType()), *_ORDER_END))

PRODUCTS = StructType(
    _fields(
        ("product_id", IntegerType()),
        ("product_name", StringType()),
        ("category", StringType()),
        ("subcategory", StringType()),
        ("brand", StringType()),
        ("list_price_ghs", MONEY),
        ("launched_on", DateType()),
    )
)

PROMOTIONS = StructType(
    _fields(
        ("promo_code", StringType()),
        ("promo_name", StringType()),
        ("category", StringType()),
        ("hero_product_id", IntegerType()),
        ("discount_pct", IntegerType()),
        ("starts_at_local", TimestampNTZType()),
        ("ends_at_local", TimestampNTZType()),
    )
)

CORRECTIONS = StructType(
    _fields(
        ("order_id", StringType()),
        ("line_no", IntegerType()),
        ("correct_discount_ghs", MONEY),
        ("reason", StringType()),
        ("raised_on", DateType()),
    )
)

# folder names spark reads as columns, typed here so they are not guessed either
OLD_EVENT_FOLDERS = StructType(_fields(("year", IntegerType()), ("month", IntegerType())))
NEW_EVENT_FOLDERS = StructType(_fields(("ingest_date", DateType())))
ORDER_FOLDERS = StructType(_fields(("export_date", DateType())))

# how each spark type is written inside a parquet file, used by the export guard
_PARQUET_NAMES = {
    "string": "string",
    "bigint": "int64",
    "int": "int32",
    "double": "double",
    "date": "date32[day]",
    "timestamp_ntz": "timestamp[us]",
    "timestamp": "timestamp[us, tz=UTC]",
    "decimal(12,2)": "decimal128(12, 2)",
}


def parquet_columns(schema: StructType) -> dict[str, str]:
    """the column names and parquet types a file with this schema must have."""
    return {field.name: _PARQUET_NAMES[field.dataType.simpleString()] for field in schema}


def with_folders(schema: StructType, folders: StructType) -> StructType:
    """add the typed folder columns to a file schema."""
    return StructType(schema.fields + folders.fields)
