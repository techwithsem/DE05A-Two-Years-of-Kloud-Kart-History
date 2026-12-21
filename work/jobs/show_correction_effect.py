"""Show, per promotion, the numbers before and after Finance's corrections (time travel)."""

from kloudkart import corrections
from kloudkart.session import get_spark


def main() -> None:
    """Print what the corrections changed, read from the tagged table versions."""
    spark = get_spark("show_correction_effect")
    print(f"order lines as tagged {corrections.BEFORE_TAG!r} against {corrections.AFTER_TAG!r}")
    corrections.effect(spark).show(100, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
