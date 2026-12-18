"""reprocess one month on its own, leaving every other month untouched."""

from kloudkart.cli import options
from kloudkart.pipeline import Run, run_all, timed
from kloudkart.session import get_spark
from kloudkart.settings import DataPaths


def main() -> None:
    """run every step for one month and print how long each step took."""
    args = options(__doc__ or "", month=True)
    spark = get_spark(f"reprocess_month_{args.month}")
    with timed(f"month {args.month}"):
        run_all(Run(spark, DataPaths(args.data), args.month))
    spark.stop()


if __name__ == "__main__":
    main()
