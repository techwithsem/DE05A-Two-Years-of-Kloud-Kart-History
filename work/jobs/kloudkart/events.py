"""Turning both storefronts' events into one clean events table."""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from kloudkart.rejects import as_rejected, first_failed_rule
from kloudkart.schemas import MONEY

# The old storefront used other names for two event types; the new names are kept
OLD_TO_NEW_NAMES = {"page_view": "view", "cart_add": "add_to_cart"}
EVENT_TYPES = ("view", "search", "add_to_cart", "wishlist", "purchase")

# A short number made from the event id, used to find repeated ids cheaply
_ID_KEY = "event_id_key"

_SHARED = ["event_id", "session_id", "product_id", "device", "city", "referrer", "order_id"]


def unify_old(df: DataFrame) -> DataFrame:
    """Bring old storefront events into the shared shape."""
    return df.select(
        *_SHARED,
        F.col("customer_id"),
        _rename_event_types(F.col("event_type")).alias("event_type"),
        F.col("event_ts").cast("timestamp").alias("event_ts"),
        F.col("price_ghs").cast(MONEY).alias("price_ghs"),
        F.lit(None).cast("string").alias("app_version"),
        F.lit("old").alias("source_platform"),
    )


def unify_new(df: DataFrame) -> DataFrame:
    """Bring new storefront events into the shared shape."""
    return df.select(
        *_SHARED,
        # The new storefront writes 0 for a shopper who is not logged in; the old one wrote null
        F.when(F.col("customer_id") != 0, F.col("customer_id")).alias("customer_id"),
        F.col("event_type"),
        F.col("event_ts"),
        (F.col("price_pesewas") / 100).cast(MONEY).alias("price_ghs"),
        F.col("app_version"),
        F.lit("new").alias("source_platform"),
    )


def with_reason(df: DataFrame) -> DataFrame:
    """Add the reason a row cannot be used, or null when it is fine."""
    rules = [
        (F.col("event_id").isNull(), "missing event id"),
        (F.col("event_ts").isNull(), "missing event time"),
        (~F.col("event_type").isin(*EVENT_TYPES), "unknown event type"),
        (
            (F.col("event_type") != "search") & F.col("product_id").isNull(),
            "missing product",
        ),
        (F.col("price_ghs") < 0, "negative price"),
    ]
    return df.withColumn("reason", first_failed_rule(rules))


def repeated_keys(checked: DataFrame) -> DataFrame:
    """The short numbers of event ids seen more than once; a small list.

    Counting an 8-byte number moves far less data than comparing whole rows. Two ids can
    share a number by chance; that only sends both down the slower path, where the full
    id decides.
    """
    counts = _usable(checked).groupBy(_ID_KEY).count()
    return counts.filter(F.col("count") > 1).select(_ID_KEY)


def clean(checked: DataFrame, repeated: DataFrame, products: DataFrame) -> DataFrame:
    """Usable events, one row per event id, with the product category added."""
    usable = _usable(checked)
    # Almost every event arrives once: those rows go straight on, and whole rows never move
    once = usable.join(F.broadcast(repeated), _ID_KEY, "left_anti")
    # An event can arrive twice (a re-sent file); the copies are identical, so keep one
    maybe_copies = usable.join(F.broadcast(repeated), _ID_KEY, "left_semi")
    one_copy = maybe_copies.dropDuplicates(["event_id"])
    categories = F.broadcast(products.select("product_id", "category"))
    return once.unionByName(one_copy).drop(_ID_KEY).join(categories, "product_id", "left")


def rejected(checked: DataFrame, repeated: DataFrame) -> DataFrame:
    """Every event row left out, with its reason."""
    broken = as_rejected(
        checked.filter(F.col("reason").isNotNull()),
        "events",
        F.col("event_id"),
        F.col("event_ts"),
    )
    maybe_copies = _usable(checked).join(F.broadcast(repeated), _ID_KEY, "left_semi")
    return broken.unionByName(_extra_copies(maybe_copies))


def _usable(checked: DataFrame) -> DataFrame:
    """Rows that passed every rule, with a short number made from the event id."""
    usable = checked.filter(F.col("reason").isNull()).drop("reason")
    return usable.withColumn(_ID_KEY, F.xxhash64("event_id"))


def _extra_copies(usable: DataFrame) -> DataFrame:
    """One rejected record for each extra copy of an event id."""
    copies = (
        usable.groupBy("event_id")
        .agg(F.count("*").alias("copies"), F.min("event_ts").alias("event_ts"))
        .filter(F.col("copies") > 1)
        .withColumn("extra", F.explode(F.sequence(F.lit(2), F.col("copies"))))
        .withColumn("reason", F.lit("resent copy of an event already loaded"))
    )
    return as_rejected(copies, "events", F.col("event_id"), F.col("event_ts"))


def _rename_event_types(event_type: Column) -> Column:
    """Map old event type names to the new ones and keep the rest."""
    renamed = event_type
    for old, new in OLD_TO_NEW_NAMES.items():
        renamed = F.when(event_type == old, F.lit(new)).otherwise(renamed)
    return renamed
