"""tests for the two-month passes of a full rebuild and the load-test copies."""

from datetime import date
from pathlib import Path
from unittest.mock import MagicMock

from pyspark.sql import SparkSession

from kloudkart import sources
from kloudkart.pipeline import Run
from kloudkart.settings import DataPaths, Month


def make_month_folders(root: Path, months: list[str]) -> DataPaths:
    """an empty old storefront folder for each month, enough to list the months."""
    for text in months:
        year, month = text.split("-")
        (root / "clickstream" / f"year={year}" / f"month={month}").mkdir(parents=True)
    return DataPaths(str(root))


def test_a_span_covers_its_months_and_ends_after_the_last() -> None:
    """a two-month span starting in december ends at the start of february."""
    span = Month(date(2025, 12, 1), span=2)
    assert span.first_days == [date(2025, 12, 1), date(2026, 1, 1)]
    assert span.next_first_day == date(2026, 2, 1)
    assert str(span) == "2025-12 to 2026-01"


def test_a_full_rebuild_covers_every_month_once_in_pairs(tmp_path: Path) -> None:
    """five months become three passes: two pairs and the last month on its own."""
    months = ["2025-09", "2025-10", "2025-11", "2025-12", "2026-01"]
    passes = Run(MagicMock(), make_month_folders(tmp_path, months)).months()
    assert [p.span for p in passes] == [2, 2, 1]
    covered = [str(Month(day)) for p in passes for day in p.first_days]
    assert covered == months


def test_a_one_month_reprocess_stays_one_month(tmp_path: Path) -> None:
    """--month always loads exactly that month, never a pair."""
    paths = make_month_folders(tmp_path, ["2025-11", "2025-12"])
    month = Month.parse("2025-11")
    assert Run(MagicMock(), paths, month).months() == [month]


def test_a_load_test_copy_gets_new_ids_and_keeps_missing_ids_missing(spark: SparkSession) -> None:
    """three copies triple the rows; extra copies are new events, a missing id stays missing."""
    df = spark.createDataFrame([("a",), (None,)], "event_id string")
    tripled = sources.with_copies(df, DataPaths("unused", copies=3))
    ids = sorted((row.event_id or "") for row in tripled.collect())
    assert ids == ["", "", "", "a", "a~2", "a~3"]
