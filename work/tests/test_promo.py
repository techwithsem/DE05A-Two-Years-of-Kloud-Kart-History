"""tests for the promotion report."""

from datetime import datetime, timedelta

from pyspark.sql import DataFrame, SparkSession

from kloudkart import promo

START = datetime(2026, 3, 10, 20, 0)


def event_rows(spark: SparkSession, per_hour: dict[datetime, int]) -> DataFrame:
    """that many fashion views in each given hour."""
    rows = [
        (f"ev{hour:%Y%m%d%H}-{n}", "view", hour + timedelta(minutes=n % 60), "Fashion")
        for hour, count in per_hour.items()
        for n in range(count)
    ]
    return spark.createDataFrame(
        rows, "event_id string, event_type string, event_ts timestamp, category string"
    )


def open_all_day(per_hour: dict[datetime, int], day: datetime) -> None:
    """one view in every other hour of that day, so the shop counts as open."""
    midnight = day.replace(hour=0)
    for hour in range(24):
        per_hour.setdefault(midnight + timedelta(hours=hour), 1)


def no_order_lines(spark: SparkSession) -> DataFrame:
    """an empty order lines table."""
    return spark.createDataFrame(
        [],
        "order_id string, status string, order_ts timestamp, category string, "
        "revenue_ghs decimal(12,2), discount_ghs decimal(12,2)",
    )


def promotion(spark: SparkSession) -> DataFrame:
    """one two-hour fashion flash sale."""
    return spark.createDataFrame(
        [("FS1", "Flash sale", "Fashion", 10, 20, START, START + timedelta(hours=2))],
        "promo_code string, promo_name string, category string, hero_product_id int, "
        "discount_pct int, starts_at timestamp, ends_at timestamp",
    )


def test_hourly_activity_has_a_row_per_category_and_an_all_row(spark: SparkSession) -> None:
    """three views in one hour appear under fashion and under all."""
    hourly = promo.hourly_activity(event_rows(spark, {START: 3}), no_order_lines(spark))
    found = {(r.category, r.views) for r in hourly.collect()}
    assert found == {("Fashion", 3), ("ALL", 3)}


def test_lift_compares_with_the_same_hours_on_earlier_weeks(spark: SparkSession) -> None:
    """30 views during the sale against 10 usual views is a 200 percent lift."""
    per_hour = {START: 20, START + timedelta(hours=1): 10}
    open_all_day(per_hour, START)
    for weeks in range(1, 5):
        per_hour[START - timedelta(weeks=weeks)] = 5
        per_hour[START - timedelta(weeks=weeks) + timedelta(hours=1)] = 5
        open_all_day(per_hour, START - timedelta(weeks=weeks))
    hourly = promo.hourly_activity(event_rows(spark, per_hour), no_order_lines(spark))
    row = promo.performance(hourly, promotion(spark)).first()
    assert row is not None
    assert (row.views, row.usual_views, row.views_lift_pct) == (30, 10.0, 200.0)
    assert row.ordinary_days_used == 4
    assert row.revenue_ghs == 0


def test_a_day_with_almost_no_activity_is_not_an_ordinary_day(spark: SparkSession) -> None:
    """an outage day (two quiet hours) is left out instead of pulling the usual down."""
    per_hour = {START: 20, START + timedelta(hours=1): 10}
    open_all_day(per_hour, START)
    for weeks in range(1, 4):
        per_hour[START - timedelta(weeks=weeks)] = 5
        per_hour[START - timedelta(weeks=weeks) + timedelta(hours=1)] = 5
        open_all_day(per_hour, START - timedelta(weeks=weeks))
    # four weeks back the shop was down: one view in each promotion hour and nothing else
    per_hour[START - timedelta(weeks=4)] = 1
    per_hour[START - timedelta(weeks=4) + timedelta(hours=1)] = 1
    hourly = promo.hourly_activity(event_rows(spark, per_hour), no_order_lines(spark))
    row = promo.performance(hourly, promotion(spark)).first()
    assert row is not None
    assert (row.ordinary_days_used, row.usual_views) == (3, 10.0)
