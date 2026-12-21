"""Tests for cleaning the order lines and applying Finance's corrections."""

from datetime import date, datetime
from decimal import Decimal

from pyspark.sql import DataFrame, SparkSession

from kloudkart import corrections, orders, schemas

PRICE = Decimal("100.00")
NO_DISCOUNT = Decimal("0.00")


def line(order_id: str, channel: str, when: datetime, exported: datetime) -> tuple[object, ...]:
    """One order line of two units at 100 cedis, in the column order of the export."""
    return (
        order_id,
        1,
        10,
        2,
        PRICE,
        NO_DISCOUNT,
        None,
        when,
        channel,
        "Accra",
        "delivered",
        exported,
    )


def new_export(
    spark: SparkSession, lines: list[tuple[object, ...]], export_date: date
) -> DataFrame:
    """Lines as the new order system exports them, with a text customer id."""
    schema = schemas.with_folders(schemas.NEW_ORDERS, schemas.ORDER_FOLDERS)
    rows = [(*row[:2], "C0000042", *row[2:], export_date) for row in lines]
    return spark.createDataFrame(rows, schema)


def empty_old_export(spark: SparkSession) -> DataFrame:
    """No lines from the old order system."""
    return spark.createDataFrame(
        [], schemas.with_folders(schemas.OLD_ORDERS, schemas.ORDER_FOLDERS)
    )


def unified(spark: SparkSession, lines: list[tuple[object, ...]]) -> DataFrame:
    """Lines through the shared unify step."""
    return orders.unify(empty_old_export(spark), new_export(spark, lines, date(2026, 1, 2)))


def test_app_orders_in_the_shifted_period_lose_one_hour(spark: SparkSession) -> None:
    """Only app orders between the first and last shifted day are moved back."""
    exported = datetime(2026, 1, 2, 2, 15)
    df = unified(
        spark,
        [
            line("KK-1", "app", datetime(2025, 6, 1, 21, 0), exported),
            line("KK-2", "web", datetime(2025, 6, 1, 21, 0), exported),
            line("KK-3", "app", datetime(2026, 6, 1, 21, 0), exported),
        ],
    )
    hours = {r.order_id: r.order_ts.hour for r in df.collect()}
    assert hours == {"KK-1": 20, "KK-2": 21, "KK-3": 21}


def test_text_customer_ids_become_numbers(spark: SparkSession) -> None:
    """A text customer id such as C0000042 becomes the number 42."""
    row = unified(spark, [line("KK-1", "web", datetime(2025, 9, 1), datetime(2025, 10, 2))]).first()
    assert row is not None
    assert row.customer_id == 42


def test_the_latest_export_of_a_line_wins(spark: SparkSession) -> None:
    """A line exported twice keeps the newer copy; the older one is rejected."""
    when = datetime(2025, 11, 20, 10, 0)
    lines = [
        line("KK-1", "web", when, datetime(2025, 12, 2)),
        line("KK-1", "web", when, datetime(2026, 1, 5)),
    ]
    checked = orders.with_reason(unified(spark, lines))
    products = spark.createDataFrame([(10, "Fashion")], "product_id int, category string")
    clean = orders.clean(checked, products).collect()
    assert [r.exported_at for r in clean] == [datetime(2026, 1, 5)]
    assert [r.reason for r in orders.rejected(checked).collect()] == [
        "replaced by a later export of the same line"
    ]


def test_awkward_corrections_are_left_out_with_a_reason(spark: SparkSession) -> None:
    """Repeated rows, missing lines, conflicting and impossible amounts."""
    lines = unified(
        spark,
        [
            line("KK-1", "app", datetime(2025, 9, 1), datetime(2025, 10, 2)),
            line("KK-2", "app", datetime(2025, 9, 1), datetime(2025, 10, 2)),
            line("KK-3", "app", datetime(2025, 9, 1), datetime(2025, 10, 2)),
        ],
    )
    raised = date(2026, 9, 18)
    raw = spark.createDataFrame(
        [
            ("KK-1", 1, Decimal("20.00"), "promo discount", raised),
            ("KK-1", 1, Decimal("20.00"), "promo discount", raised),
            ("KK-9", 1, Decimal("5.00"), "refund", raised),
            ("KK-2", 1, Decimal("10.00"), "promo discount", raised),
            ("KK-2", 1, Decimal("30.00"), "promo discount", raised),
            ("KK-3", 1, Decimal("999.00"), "promo discount", raised),
        ],
        schemas.CORRECTIONS,
    )
    checked = corrections.with_reason(raw, lines)
    usable = corrections.usable(checked).collect()
    reasons = sorted(r.reason for r in corrections.rejected(checked).collect())
    assert [(r.order_id, r.new_revenue_ghs) for r in usable] == [("KK-1", Decimal("180.00"))]
    assert reasons == [
        "conflicting amounts for the same line",
        "conflicting amounts for the same line",
        "impossible discount",
        "order line not found",
        "repeated row in the correction list",
    ]
