"""Check that every raw row is in a clean table or in the rejected rows."""

from kloudkart.cli import options
from kloudkart.pipeline import Run, check_row_counts
from kloudkart.session import get_spark
from kloudkart.settings import DataPaths


def main() -> None:
    """Count raw, clean and rejected rows; exit with an error if they do not add up."""
    args = options(__doc__ or "")
    spark = get_spark("check_counts")
    check_row_counts(Run(spark, DataPaths(args.data)))
    spark.stop()


if __name__ == "__main__":
    main()
