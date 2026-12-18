"""the command line options every job shares."""

import argparse

from kloudkart.settings import DEFAULT_DATA_ROOT, Month


def options(description: str, *, month: bool = False) -> argparse.Namespace:
    """read --data (and --month when the job needs one) from the command line."""
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument(
        "--data",
        default=DEFAULT_DATA_ROOT,
        help=f"generated data folder inside the container (default {DEFAULT_DATA_ROOT})",
    )
    if month:
        parser.add_argument("--month", required=True, type=Month.parse, help="month as yyyy-mm")
    return parser.parse_args()
