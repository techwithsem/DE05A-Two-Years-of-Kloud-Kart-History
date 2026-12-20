"""tests for writing finance's corrections into the order lines, and reading their effect."""

from collections.abc import Iterator
from decimal import Decimal

import pytest
from pyspark.sql import DataFrame, SparkSession

from kloudkart import corrections, tables
from kloudkart.settings import ORDER_LINES

LINES = (
    "order_id string, line_no int, promo_code string, "
    "discount_ghs decimal(12,2), revenue_ghs decimal(12,2)"
)
FIXES = (
    "order_id string, line_no int, correct_discount_ghs decimal(12,2), "
    "correction_reason string, new_revenue_ghs decimal(12,2)"
)


@pytest.fixture(name="order_lines")
def fixture_order_lines(spark: SparkSession) -> Iterator[str]:
    """two order lines of one promotion, in a table dropped again after the test."""
    tables.ensure_namespace(spark)
    rows = [
        ("o1", 1, "P1", Decimal("5.00"), Decimal("95.00")),
        ("o2", 1, "P1", Decimal("0.00"), Decimal("50.00")),
    ]
    spark.createDataFrame(rows, LINES).writeTo(ORDER_LINES).using("iceberg").create()
    yield ORDER_LINES
    spark.sql(f"DROP TABLE IF EXISTS {ORDER_LINES} PURGE")


def fix_first_line(spark: SparkSession) -> DataFrame:
    """one usable correction: line o1/1 gets a 10 cedi discount, so 90 cedis of revenue."""
    rows = [("o1", 1, Decimal("10.00"), "wrong promo code", Decimal("90.00"))]
    return spark.createDataFrame(rows, FIXES)


def test_a_correction_changes_its_line_once(spark: SparkSession, order_lines: str) -> None:
    """the corrected line gets the new numbers; the other line and a second run change nothing."""
    corrections.apply(spark, fix_first_line(spark))
    corrections.apply(spark, fix_first_line(spark))
    found = {
        row["order_id"]: (row["discount_ghs"], row["revenue_ghs"])
        for row in spark.table(order_lines).collect()
    }
    assert found == {
        "o1": (Decimal("10.00"), Decimal("90.00")),
        "o2": (Decimal("0.00"), Decimal("50.00")),
    }


def test_the_reason_is_kept_once_the_table_has_the_column(
    spark: SparkSession, order_lines: str
) -> None:
    """after the mid-lab change, each corrected line says why; the others stay empty."""
    spark.sql(f"ALTER TABLE {order_lines} ADD COLUMNS (correction_reason string)")
    corrections.apply(spark, fix_first_line(spark))
    found = {
        row["order_id"]: row["correction_reason"] for row in spark.table(order_lines).collect()
    }
    assert found == {"o1": "wrong promo code", "o2": None}


def test_the_effect_compares_the_two_tagged_versions(spark: SparkSession, order_lines: str) -> None:
    """per promotion: lines changed, and discount and revenue before and after, by time travel."""
    tables.tag_current(spark, order_lines, corrections.BEFORE_TAG)
    corrections.apply(spark, fix_first_line(spark))
    tables.tag_current(spark, order_lines, corrections.AFTER_TAG)
    found = [row.asDict() for row in corrections.effect(spark).collect()]
    assert found == [
        {
            "promo_code": "P1",
            "lines_corrected": 1,
            "discount_before_ghs": Decimal("5.00"),
            "discount_after_ghs": Decimal("10.00"),
            "revenue_before_ghs": Decimal("95.00"),
            "revenue_after_ghs": Decimal("90.00"),
        }
    ]
