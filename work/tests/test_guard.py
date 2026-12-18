"""tests for the export guard and the month helper."""

from datetime import date, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from kloudkart import guard, schemas
from kloudkart.settings import Month


def write_order_file(folder: Path, discount_type: pa.DataType) -> Path:
    """one order export file whose discount column has the given type."""
    expected = schemas.parquet_columns(schemas.NEW_ORDERS)
    fields = [pa.field(name, pa.string()) for name in expected]
    fields[[f.name for f in fields].index("discount_ghs")] = pa.field("discount_ghs", discount_type)
    folder.mkdir(parents=True)
    path = folder / "part-00000.parquet"
    pq.write_table(pa.schema(fields).empty_table(), path)
    return path


def test_a_retyped_column_stops_the_run_with_its_name(tmp_path: Path) -> None:
    """a discount written as text is named in the error."""
    path = write_order_file(tmp_path / "export_date=2026-10-02", pa.string())
    with pytest.raises(guard.ExportChangedError, match="column discount_ghs is string"):
        guard.check_parquet(path, schemas.NEW_ORDERS)


def test_missing_and_extra_columns_are_both_named(tmp_path: Path) -> None:
    """a renamed column shows up as one missing and one extra column."""
    expected = {"order_id": "string", "discount_ghs": "decimal128(12, 2)"}
    found = {"order_id": "string", "discount": "decimal128(12, 2)"}
    with pytest.raises(
        guard.ExportChangedError, match="missing column discount_ghs; extra column discount"
    ):
        guard.compare_columns(tmp_path, expected, found)


def test_month_bounds() -> None:
    """december runs to the first of january."""
    month = Month.parse("2025-12")
    assert (month.start, month.end) == (datetime(2025, 12, 1), datetime(2026, 1, 1))
    assert month.next_first_day == date(2026, 1, 1)
    assert str(month) == "2025-12"
