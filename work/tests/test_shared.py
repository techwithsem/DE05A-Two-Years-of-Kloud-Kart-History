"""Tests for the shared helpers: rejected rows, the count check, promotions and options."""

from datetime import date

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from kloudkart import cli, counts, reference, rejects
from kloudkart.settings import DEFAULT_DATA_ROOT, Month


def count_rows(spark: SparkSession, raw: int, clean: int, rejected: int) -> DataFrame:
    """One line of the count table, shaped like row_counts gives it."""
    df = spark.createDataFrame(
        [("events", date(2025, 11, 1), raw, clean, rejected)],
        "source string, record_month date, raw_rows long, clean_rows long, rejected_rows long",
    )
    return df.withColumn(
        "balanced", F.col("raw_rows") == F.col("clean_rows") + F.col("rejected_rows")
    )


def promotion_rows(spark: SparkSession, starts: str, ends: str) -> DataFrame:
    """One promotion as the raw calendar holds it."""
    return spark.createDataFrame(
        [("FS1", "flash sale", "Fashion", 9001, 20, starts, ends)],
        "promo_code string, promo_name string, category string, hero_product_id int, "
        "discount_pct int, starts_at_local string, ends_at_local string",
    )


def test_the_first_broken_rule_gives_the_reason(spark: SparkSession) -> None:
    """A row that breaks two rules is rejected for the first one; a good row gets no reason."""
    df = spark.createDataFrame([(-1, None), (-1, "x"), (5, "x")], "price int, name string")
    reason = rejects.first_failed_rule(
        [(F.col("name").isNull(), "no name"), (F.col("price") < 0, "negative price")]
    )
    got = [row.reason for row in df.select(reason.alias("reason")).collect()]
    assert got == ["no name", "negative price", None]


def test_a_rejected_row_keeps_its_source_key_and_month(spark: SparkSession) -> None:
    """Rejected rows all share one shape, filed under the month the row belongs to."""
    df = spark.createDataFrame(
        [("ev1", "2025-11-28 10:15:00", "duplicate")],
        "event_id string, ts string, reason string",
    )
    row = rejects.as_rejected(df, "events", F.col("event_id"), F.to_timestamp("ts")).first()
    assert row is not None
    assert row.asDict() == {
        "source": "events",
        "reason": "duplicate",
        "record_key": "ev1",
        "record_month": date(2025, 11, 1),
    }


def test_balanced_counts_pass(spark: SparkSession) -> None:
    """Raw = clean + rejected raises nothing."""
    counts.fail_if_unbalanced(count_rows(spark, raw=10, clean=8, rejected=2))


def test_unbalanced_counts_stop_with_the_month_and_numbers(spark: SparkSession) -> None:
    """A row missing from both tables stops the run and names where."""
    with pytest.raises(counts.CountsDoNotAddUpError, match=r"events 2025-11-01: raw 10 != clean 8"):
        counts.fail_if_unbalanced(count_rows(spark, raw=10, clean=8, rejected=1))


def test_promotion_times_become_timestamps(spark: SparkSession) -> None:
    """Local times are read as UTC timestamps, since Ghana keeps UTC all year."""
    promos = reference.promotions(
        promotion_rows(spark, "2026-03-10 20:00:00", "2026-03-10 22:00:00")
    )
    row = promos.first()
    assert row is not None
    assert (row.starts_at.hour, row.ends_at.hour) == (20, 22)
    reference.check_promotions(promos)


@pytest.mark.parametrize(
    ("starts", "ends"),
    [
        ("2026-03-10 20:30:00", "2026-03-10 22:00:00"),
        ("2026-03-10 22:00:00", "2026-03-10 20:00:00"),
    ],
)
def test_a_promotion_off_the_hour_or_backwards_stops_the_run(
    spark: SparkSession, starts: str, ends: str
) -> None:
    """The report counts whole hours, so a half-hour start or an end before the start is refused."""
    promos = reference.promotions(promotion_rows(spark, starts, ends))
    with pytest.raises(ValueError, match="1 promotions"):
        reference.check_promotions(promos)


def test_options_default_to_the_full_history(monkeypatch: pytest.MonkeyPatch) -> None:
    """With no options a job reads the full history, once."""
    monkeypatch.setattr("sys.argv", ["build_history.py"])
    args = cli.options("test", load_test=True)
    assert (args.data, args.copies) == (DEFAULT_DATA_ROOT, 1)


def test_month_option_is_parsed(monkeypatch: pytest.MonkeyPatch) -> None:
    """--month 2025-11 becomes that month."""
    monkeypatch.setattr("sys.argv", ["reprocess_month.py", "--month", "2025-11"])
    args = cli.options("test", month=True)
    assert args.month == Month(date(2025, 11, 1))


def test_month_option_is_required_when_the_job_needs_it(monkeypatch: pytest.MonkeyPatch) -> None:
    """A month job without --month stops instead of guessing."""
    monkeypatch.setattr("sys.argv", ["reprocess_month.py"])
    with pytest.raises(SystemExit):
        cli.options("test", month=True)
