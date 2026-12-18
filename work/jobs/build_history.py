"""rebuild every curated table from the raw exports, end to end."""

from kloudkart.cli import options
from kloudkart.pipeline import Run, run_all, timed
from kloudkart.session import get_spark
from kloudkart.settings import DataPaths


def main() -> None:
    """run the full rebuild and print how long each step took."""
    args = options(__doc__ or "", load_test=True)
    spark = get_spark("build_history")
    with timed("full rebuild"):
        run_all(Run(spark, DataPaths(args.data, args.copies)))
    spark.stop()


if __name__ == "__main__":
    main()
