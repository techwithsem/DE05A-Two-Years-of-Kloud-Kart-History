"""the steps of a full rebuild or a one-month reprocess, in order.

events, the big table, are always loaded one month at a time: a full rebuild
runs the same month step for every month. that keeps spark's scratch space
small on this disk, and it means a reprocessed month matches a full rebuild.
"""

import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from uuid import uuid4

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import partitioning

from kloudkart import corrections, counts, events, orders, promo, reference, sources, tables
from kloudkart.guard import check_exports
from kloudkart.settings import (
    EVENTS,
    HISTORY_READ_TASKS,
    HOURLY_ACTIVITY,
    ORDER_LINES,
    PRODUCTS,
    PROMO_PERFORMANCE,
    PROMOTIONS,
    REJECTED_ROWS,
    ROW_COUNTS,
    DataPaths,
    Month,
)

FULL_BUILD_TAG = "full_build"
# most tasks one month of events is split into (4 cores, 4 rounds)
MONTH_TASKS = 16
# a full rebuild loads this many months per pass. each pass reads its months' folders
# plus the late-arrival folders after them, so two months per pass reads those once
# instead of twice (measured: 18 to 28% faster, docs/runtime_report.md). each extra month
# per pass keeps another month of rows in memory at once.
MONTHS_PER_PASS = 2


@dataclass(frozen=True)
class Run:
    """one run of the pipeline: where the data is, which month (none = all), and its id."""

    spark: SparkSession
    paths: DataPaths
    month: Month | None = None
    run_id: str = field(default_factory=lambda: uuid4().hex[:12])

    def rows_in_scope(self, column: str) -> Column:
        """the rows this run replaces: all of them, or one month of them."""
        if self.month is None:
            return F.lit(col=True)
        return (F.col(column) >= self.month.start) & (F.col(column) < self.month.end)

    def rejected_in_scope(self, source: str) -> Column:
        """the rejected rows of one source that this run replaces."""
        same_source = F.col("source") == source
        if self.month is None:
            return same_source
        in_months = (F.col("record_month") >= self.month.first_day) & (
            F.col("record_month") < self.month.next_first_day
        )
        return same_source & in_months

    def months(self) -> list[Month]:
        """the months this run loads events for, as one pass each."""
        if self.month:
            return [self.month]
        every = sources.event_months(self.paths)
        return [
            Month(every[i].first_day, span=len(every[i : i + MONTHS_PER_PASS]))
            for i in range(0, len(every), MONTHS_PER_PASS)
        ]


@contextmanager
def timed(step: str) -> Iterator[None]:
    """print how long a step took, for the measurement report."""
    started = time.perf_counter()
    yield
    print(f"  {step:<22} {time.perf_counter() - started:8.1f} s", flush=True)


def run_all(run: Run) -> None:
    """every step, in order; stops at the first problem."""
    scope = "all months" if run.month is None else f"month {run.month}"
    print(f"run {run.run_id}: {scope} from {run.paths.root}", flush=True)
    with timed("check exports"):
        check_exports(run.paths)
    tables.ensure_namespace(run.spark)
    with timed("reference tables"):
        load_reference(run)
    full = run.month is None
    with timed("events"):
        for month in run.months():
            with timed(f"events {month}"):
                load_events(replace(run, month=month))
        if full:
            reject_events_without_time(run)
    with timed("order lines"):
        load_order_lines(run)
    with timed("corrections"):
        # only a full rebuild starts from uncorrected lines, so only it moves the audit tags
        if full:
            tables.tag_current(run.spark, ORDER_LINES, corrections.BEFORE_TAG)
        apply_corrections(run)
        if full:
            tables.tag_current(run.spark, ORDER_LINES, corrections.AFTER_TAG)
    with timed("promotion report"):
        build_promotion_report(run)
    with timed("row counts"):
        check_row_counts(run)
    if full:
        for table in (EVENTS, ORDER_LINES, HOURLY_ACTIVITY):
            tables.tag_current(run.spark, table, FULL_BUILD_TAG)


def load_reference(run: Run) -> None:
    """products and promotions; small, so always replaced whole."""
    products = sources.products(run.spark, run.paths)
    promos = reference.promotions(sources.promotions(run.spark, run.paths))
    reference.check_promotions(promos)
    _replace(run, products, PRODUCTS, F.lit(col=True))
    _replace(run, promos, PROMOTIONS, F.lit(col=True))


def load_events(run: Run) -> None:
    """one pass of clean events from both storefronts, and the rejected ones."""
    # the small-file months split into about 1,000 read tasks, and each task would write
    # its own tiny file; at most 16 per month keeps all cores busy and a month in a few files
    span = run.month.span if run.month else 1
    in_month = _raw_events(run).filter(run.rows_in_scope("event_ts"))
    in_month = in_month.coalesce(MONTH_TASKS * span)
    # read the month once and reuse it for the clean rows, the rejects and the copies
    checked = events.with_reason(in_month).persist()
    # the repeated ids are needed for the clean rows and for the rejected copies; count once
    repeated = events.repeated_keys(checked).persist()
    clean = events.clean(checked, repeated, run.spark.table(PRODUCTS))
    _replace(run, clean, EVENTS, run.rows_in_scope("event_ts"), [partitioning.months("event_ts")])
    _replace_rejected(run, events.rejected(checked, repeated), "events")
    repeated.unpersist()
    checked.unpersist()


def reject_events_without_time(run: Run) -> None:
    """events with no time belong to no month, so a full rebuild rejects them on their own."""
    no_time = _raw_events(run).filter(F.col("event_ts").isNull()).coalesce(HISTORY_READ_TASKS)
    timeless = events.with_reason(no_time)
    which = (F.col("source") == "events") & F.col("record_month").isNull()
    rejected = events.rejected(timeless, events.repeated_keys(timeless))
    _replace(run, rejected, REJECTED_ROWS, which)


def load_order_lines(run: Run) -> None:
    """clean order lines from both order systems, and the rejected ones."""
    raw = orders.unify(
        sources.old_orders(run.spark, run.paths), sources.new_orders(run.spark, run.paths)
    )
    if run.month is not None:
        raw = raw.filter(run.rows_in_scope("order_ts"))
    checked = orders.with_reason(raw)
    clean = orders.clean(checked, run.spark.table(PRODUCTS))
    _replace(
        run, clean, ORDER_LINES, run.rows_in_scope("order_ts"), [partitioning.months("order_ts")]
    )
    _replace_rejected(run, orders.rejected(checked), "order_lines")


def apply_corrections(run: Run) -> None:
    """merge finance's corrections and keep the ones left out, with why."""
    raw = sources.corrections(run.spark, run.paths)
    checked = corrections.with_reason(raw, run.spark.table(ORDER_LINES)).cache()
    corrections.apply(run.spark, corrections.usable(checked))
    _replace_rejected(run, corrections.rejected(checked), "corrections", whole_source=True)
    checked.unpersist()


def refresh_after_corrections(run: Run) -> None:
    """re-apply the corrections, then refresh the promotion report and the row counts."""
    apply_corrections(run)
    build_promotion_report(run)
    check_row_counts(run)


def build_promotion_report(run: Run) -> None:
    """hourly activity for the run's months, then the per-promotion table."""
    in_events = run.spark.table(EVENTS).filter(run.rows_in_scope("event_ts"))
    in_orders = run.spark.table(ORDER_LINES).filter(run.rows_in_scope("order_ts"))
    hourly = promo.hourly_activity(in_events, in_orders)
    _replace(
        run,
        hourly,
        HOURLY_ACTIVITY,
        run.rows_in_scope("hour_start"),
        [partitioning.months("hour_start")],
    )
    report = promo.performance(run.spark.table(HOURLY_ACTIVITY), run.spark.table(PROMOTIONS))
    _replace(run, report, PROMO_PERFORMANCE, F.lit(col=True))


def check_row_counts(run: Run) -> None:
    """save the row counts with this run's id, then stop if they do not add up."""
    found = counts.row_counts(run.spark, run.paths, run.month).cache()
    stamped = found.withColumns(
        {"run_id": F.lit(run.run_id), "checked_at": F.lit(datetime.now(tz=UTC))}
    )
    tables.ensure_table(stamped, ROW_COUNTS)
    tables.append_rows(stamped, ROW_COUNTS, run.run_id)
    found.show(100, truncate=False)
    counts.fail_if_unbalanced(found)
    found.unpersist()


def _raw_events(run: Run) -> DataFrame:
    """both storefronts' events in one shape, from the folders that can hold the run's month."""
    old = events.unify_old(sources.old_events(run.spark, run.paths, run.month))
    return old.unionByName(events.unify_new(sources.new_events(run.spark, run.paths, run.month)))


def _replace(
    run: Run, df: DataFrame, table: str, which: Column, partition: list[Column] | None = None
) -> None:
    """create the table if needed, then swap in the run's rows."""
    tables.ensure_table(df, table, partition)
    tables.replace_rows(df, table, which, run.run_id)


def _replace_rejected(
    run: Run, rejected: DataFrame, source: str, *, whole_source: bool = False
) -> None:
    """swap in one source's rejected rows for the run's scope."""
    which = F.col("source") == source if whole_source else run.rejected_in_scope(source)
    _replace(run, rejected, REJECTED_ROWS, which, [F.col("source"), F.col("record_month")])
