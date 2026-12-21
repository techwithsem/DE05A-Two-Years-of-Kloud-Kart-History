"""The command line options every job shares."""

import argparse

from kloudkart.settings import DEFAULT_DATA_ROOT, Month


def options(
    description: str, *, month: bool = False, load_test: bool = False
) -> argparse.Namespace:
    """Read --data (and --month or --copies when the job takes one) from the command line."""
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument(
        "--data",
        default=DEFAULT_DATA_ROOT,
        help=f"generated data folder inside the container (default {DEFAULT_DATA_ROOT})",
    )
    if month:
        parser.add_argument("--month", required=True, type=Month.parse, help="month as yyyy-mm")
    if load_test:
        parser.add_argument(
            "--copies",
            type=int,
            default=1,
            help="load test only: read every export this many times (3 = triple volume)",
        )
    return parser.parse_args()
