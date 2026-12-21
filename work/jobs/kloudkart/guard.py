"""Stop the run loudly when an export does not look the way the pipeline expects.

A renamed or retyped column would otherwise be read as empty values and turn
into wrong numbers without any error. This check runs before anything is read.
"""

import csv
import re
from datetime import date
from pathlib import Path

import pyarrow.parquet as pq
from pyspark.sql.types import StructType

from kloudkart import schemas
from kloudkart.settings import NEW_ORDER_EXPORTS_FROM, DataPaths

_OLD_EVENT_FOLDER = re.compile(r"year=\d{4}/month=\d{2}")
_NEW_EVENT_FOLDER = re.compile(r"ingest_date=\d{4}-\d{2}-\d{2}")
_ORDER_FOLDER = re.compile(r"export_date=(\d{4}-\d{2}-\d{2})")
_KNOWN_TOP_FOLDERS = {"clickstream", "orders", "reference", "corrections"}


class ExportChangedError(RuntimeError):
    """An export file does not match its written-down schema."""


def check_exports(paths: DataPaths) -> int:
    """Check every raw file and return how many were checked."""
    if not paths.exists():
        message = f"data folder {paths.root} does not exist. generate it first (see readme)."
        raise ExportChangedError(message)
    _check_top_folders(Path(paths.root))
    checked = _check_events(Path(paths.clickstream)) + _check_orders(Path(paths.orders))
    check_parquet(Path(paths.products), schemas.PRODUCTS)
    _check_csv_header(Path(paths.promotions), schemas.PROMOTIONS)
    _check_csv_header(Path(paths.corrections), schemas.CORRECTIONS)
    return checked + 3


def _check_top_folders(root: Path) -> None:
    """Fail on anything unexpected dropped next to the history."""
    unknown = sorted(entry.name for entry in root.iterdir() if entry.name not in _KNOWN_TOP_FOLDERS)
    if unknown:
        message = f"unexpected entries in {root}: {unknown}. stopping so nothing is misread."
        raise ExportChangedError(message)


def _check_events(folder: Path) -> int:
    """Check each event file against the schema of the storefront that wrote it."""
    files = sorted(folder.rglob("*.parquet"))
    for file in files:
        place = file.parent.relative_to(folder).as_posix()
        if _OLD_EVENT_FOLDER.fullmatch(place):
            check_parquet(file, schemas.OLD_EVENTS)
        elif _NEW_EVENT_FOLDER.fullmatch(place):
            check_parquet(file, schemas.NEW_EVENTS)
        else:
            message = f"event file in an unknown folder: {file}. stopping so nothing is misread."
            raise ExportChangedError(message)
    return len(files)


def _check_orders(folder: Path) -> int:
    """Check each order file against the schema of the system that exported it."""
    files = sorted(folder.rglob("*.parquet"))
    for file in files:
        match = _ORDER_FOLDER.fullmatch(file.parent.relative_to(folder).as_posix())
        if match is None:
            message = f"order file in an unknown folder: {file}. stopping so nothing is misread."
            raise ExportChangedError(message)
        exported = date.fromisoformat(match.group(1))
        is_new = exported >= NEW_ORDER_EXPORTS_FROM
        check_parquet(file, schemas.NEW_ORDERS if is_new else schemas.OLD_ORDERS)
    return len(files)


def check_parquet(file: Path, expected: StructType) -> None:
    """Compare the columns stored in one Parquet file with the expected ones."""
    found = {field.name: str(field.type) for field in pq.read_schema(file)}
    compare_columns(file, schemas.parquet_columns(expected), found)


def _check_csv_header(file: Path, expected: StructType) -> None:
    """Compare the header line of a CSV file with the expected column names."""
    with file.open(newline="", encoding="utf-8") as handle:
        header = next(csv.reader(handle), [])
    if header != expected.fieldNames():
        message = f"{file}: columns are {header}, expected {expected.fieldNames()}. stopping."
        raise ExportChangedError(message)


def compare_columns(file: Path, expected: dict[str, str], found: dict[str, str]) -> None:
    """Raise a clear message naming every missing, extra or retyped column."""
    problems = [f"missing column {name}" for name in expected if name not in found]
    problems += [f"extra column {name}" for name in found if name not in expected]
    problems += [
        f"column {name} is {found[name]}, expected {kind}"
        for name, kind in expected.items()
        if name in found and found[name] != kind
    ]
    if problems:
        message = f"{file}: {'; '.join(problems)}. stopping so no wrong numbers are written."
        raise ExportChangedError(message)
