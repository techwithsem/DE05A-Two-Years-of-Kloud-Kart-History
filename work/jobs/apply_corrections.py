"""apply finance's corrections again, then refresh the promotion report and the counts."""

from kloudkart.cli import options
from kloudkart.pipeline import Run, refresh_after_corrections
from kloudkart.session import get_spark
from kloudkart.settings import DataPaths


def main() -> None:
    """re-apply the correction list; safe to run any number of times."""
    args = options(__doc__ or "")
    spark = get_spark("apply_corrections")
    refresh_after_corrections(Run(spark, DataPaths(args.data)))
    spark.stop()


if __name__ == "__main__":
    main()
