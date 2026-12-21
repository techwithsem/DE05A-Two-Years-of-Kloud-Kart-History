"""Names, folders and fixed facts that every job shares."""

import os
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path

# The Iceberg catalog "lake" is set up by spark-defaults.conf
# a load test can point every table at another namespace, leaving lake.kk untouched
NAMESPACE = os.environ.get("KK_NAMESPACE", "lake.kk")
EVENTS = f"{NAMESPACE}.events"
ORDER_LINES = f"{NAMESPACE}.order_lines"
PRODUCTS = f"{NAMESPACE}.products"
PROMOTIONS = f"{NAMESPACE}.promotions"
REJECTED_ROWS = f"{NAMESPACE}.rejected_rows"
ROW_COUNTS = f"{NAMESPACE}.row_counts"
HOURLY_ACTIVITY = f"{NAMESPACE}.hourly_activity"
PROMO_PERFORMANCE = f"{NAMESPACE}.promo_performance"

# The tables a full rebuild or a month reprocess writes to
CURATED_TABLES = (EVENTS, ORDER_LINES, PRODUCTS, PROMOTIONS, REJECTED_ROWS, HOURLY_ACTIVITY)

DEFAULT_DATA_ROOT = "/home/jovyan/data/history"

# Order exports from this date on come from the new platform, where customer_id is text
NEW_ORDER_EXPORTS_FROM = date(2025, 8, 2)

# App orders made on these days were recorded one hour late (see docs/data_findings.md)
CLOCK_SHIFT_CHANNEL = "app"
CLOCK_SHIFT_FIRST_DAY = date(2025, 3, 1)
CLOCK_SHIFT_LAST_DAY = date(2026, 4, 30)

# New platform events arrive up to 7 days late; read 10 days past a month to be safe
LATE_ARRIVAL_DAYS = 10

# Most tasks a read of all raw events is split into. The 8,832 small files would
# otherwise give about 2,400 tasks that each take longer to start than to run
HISTORY_READ_TASKS = 64

# Statuses whose money Kloud Kart keeps (cancelled and returned money goes back)
KEPT_STATUSES = ("delivered", "pending")

# Ordinary days compared with a promotion: the same weekday and hours, 1 to 4 weeks before
BASELINE_WEEKS = 4

# A day counts as an ordinary open day only with activity in at least this many hours
OPEN_HOURS = 12


@dataclass(frozen=True)
class DataPaths:
    """Where each raw export lives under one generated data folder.

    Copies above 1 is for load tests only: every event and order export is read that
    many times, and each extra copy gets its own ids, so it counts as new data.
    """

    root: str
    copies: int = 1

    @property
    def clickstream(self) -> str:
        """Folder with the storefront events."""
        return f"{self.root}/clickstream"

    @property
    def orders(self) -> str:
        """Folder with the monthly order exports."""
        return f"{self.root}/orders"

    @property
    def products(self) -> str:
        """The product catalogue file."""
        return f"{self.root}/reference/products.parquet"

    @property
    def promotions(self) -> str:
        """Marketing's promotion calendar."""
        return f"{self.root}/reference/promotions.csv"

    @property
    def corrections(self) -> str:
        """Finance's list of order lines to correct."""
        return f"{self.root}/corrections/finance_corrections.csv"

    def exists(self) -> bool:
        """True when the data folder is there."""
        return Path(self.root).is_dir()


@dataclass(frozen=True)
class Month:
    """One calendar month, or a few months in a row read in one pass (span).

    A one-month reprocess always uses one month. A full rebuild reads two at a time,
    so the late-arrival folders between them are read once, not twice.
    """

    first_day: date
    span: int = 1

    @classmethod
    def parse(cls, text: str) -> "Month":
        """Read a month written as yyyy-mm."""
        return cls(date.fromisoformat(f"{text}-01"))

    @property
    def first_days(self) -> list[date]:
        """The first day of each month in the span."""
        days = [self.first_day]
        for _ in range(self.span - 1):
            days.append(_month_after(days[-1]))
        return days

    @property
    def next_first_day(self) -> date:
        """The first day of the month after the span."""
        return _month_after(self.first_days[-1])

    @property
    def start(self) -> datetime:
        """Midnight at the start of the month."""
        return datetime.combine(self.first_day, datetime.min.time())

    @property
    def end(self) -> datetime:
        """Midnight at the start of the next month (not included)."""
        return datetime.combine(self.next_first_day, datetime.min.time())

    def __str__(self) -> str:
        """The month as yyyy-mm, or the first and last month of a span."""
        first, last = self.first_days[0], self.first_days[-1]
        if first == last:
            return first.strftime("%Y-%m")
        return f"{first:%Y-%m} to {last:%Y-%m}"


def _month_after(first_day: date) -> date:
    """The first day of the month after the one starting on first_day."""
    return (first_day + timedelta(days=32)).replace(day=1)
