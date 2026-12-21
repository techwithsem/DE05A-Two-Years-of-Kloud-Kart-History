"""Tests for cleaning the storefront events."""

from datetime import datetime
from decimal import Decimal

from pyspark.sql import DataFrame, SparkSession

from kloudkart import events, schemas

WHEN = datetime(2026, 2, 10, 20, 0)


def old_rows(spark: SparkSession, rows: list[tuple[object, ...]]) -> DataFrame:
    """Old storefront rows: id, customer, product, type, price."""
    full = [
        (e, "S1", c, p, t, WHEN, price, "android", "Accra", "direct", None)
        for e, c, p, t, price in rows
    ]
    return spark.createDataFrame(full, schemas.OLD_EVENTS)


def new_rows(spark: SparkSession, rows: list[tuple[object, ...]]) -> DataFrame:
    """New storefront rows: id, customer, product, type, price in pesewas."""
    full = [
        (e, "s-1", c, p, t, WHEN, price, "ios", "Tema", "google", None, "5.4.4")
        for e, c, p, t, price in rows
    ]
    return spark.createDataFrame(full, schemas.NEW_EVENTS)


def products(spark: SparkSession) -> DataFrame:
    """One product in one category."""
    return spark.createDataFrame([(10, "Fashion")], "product_id int, category string")


def test_old_names_become_new_names(spark: SparkSession) -> None:
    """The old names page_view and cart_add are renamed; other names are kept."""
    df = events.unify_old(
        old_rows(
            spark,
            [
                ("E1", 1, 10, "page_view", 5.0),
                ("E2", 1, 10, "cart_add", 5.0),
                ("E3", 1, 10, "purchase", 5.0),
            ],
        )
    )
    assert sorted(r.event_type for r in df.collect()) == ["add_to_cart", "purchase", "view"]


def test_new_prices_turn_into_cedis_and_zero_customer_into_null(spark: SparkSession) -> None:
    """12_550 pesewas is 125.50 cedis; customer 0 means not logged in."""
    row = events.unify_new(new_rows(spark, [("ev1", 0, 10, "view", 12_550)])).first()
    assert row is not None
    assert row.price_ghs == Decimal("125.50")
    assert row.customer_id is None


def test_bad_rows_get_a_reason(spark: SparkSession) -> None:
    """Unknown types and non-search events with no product are rejected."""
    df = events.with_reason(
        events.unify_new(
            new_rows(
                spark,
                [
                    ("ev1", 5, 10, "view", 100),
                    ("ev2", 5, 10, "teleport", 100),
                    ("ev3", 5, None, "view", 100),
                    ("ev4", 5, None, "search", None),
                ],
            )
        )
    )
    reasons = {r.event_id: r.reason for r in df.collect()}
    assert reasons == {
        "ev1": None,
        "ev2": "unknown event type",
        "ev3": "missing product",
        "ev4": None,
    }


def test_resent_copies_are_kept_once_and_counted(spark: SparkSession) -> None:
    """Three copies of one event and one single event: two clean rows, two rejected records."""
    rows: list[tuple[object, ...]] = [("ev1", 5, 10, "view", 100)] * 3
    rows.append(("ev2", 5, 10, "view", 100))
    checked = events.with_reason(events.unify_new(new_rows(spark, rows)))
    repeated = events.repeated_keys(checked)
    clean = events.clean(checked, repeated, products(spark)).collect()
    rejected = events.rejected(checked, repeated).collect()
    assert sorted(r.event_id for r in clean) == ["ev1", "ev2"]
    assert {r.category for r in clean} == {"Fashion"}
    assert [r.reason for r in rejected] == ["resent copy of an event already loaded"] * 2
    assert {r.record_key for r in rejected} == {"ev1"}
