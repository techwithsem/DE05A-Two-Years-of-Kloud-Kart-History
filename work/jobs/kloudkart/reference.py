"""the small reference tables: products and promotions."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def promotions(raw: DataFrame) -> DataFrame:
    """the promotion calendar with its times as utc timestamps.

    ghana keeps utc all year with no summer time, so local time is utc time.
    """
    return raw.select(
        "promo_code",
        "promo_name",
        "category",
        "hero_product_id",
        "discount_pct",
        F.col("starts_at_local").cast("timestamp").alias("starts_at"),
        F.col("ends_at_local").cast("timestamp").alias("ends_at"),
    )


def check_promotions(promos: DataFrame) -> None:
    """stop if a promotion does not start and end on the hour; the report relies on it."""
    off_the_hour = promos.filter(
        (F.minute("starts_at") != 0)
        | (F.minute("ends_at") != 0)
        | (F.col("ends_at") <= F.col("starts_at"))
    ).count()
    if off_the_hour:
        message = f"{off_the_hour} promotions do not run from one whole hour to a later one."
        raise ValueError(message)
