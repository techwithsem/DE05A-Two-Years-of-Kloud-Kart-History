"""builds the one spark session each job uses."""

from pyspark import SparkConf
from pyspark.sql import SparkSession

# settings chosen from measured runs (see docs/runtime_report.md).
# a value passed with --conf on spark-submit wins, so tuning runs need no code change.
TUNED = {
    "spark.sql.shuffle.partitions": "64",
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.coalescePartitions.enabled": "true",
    "spark.sql.adaptive.skewJoin.enabled": "true",
    "spark.sql.adaptive.advisoryPartitionSizeInBytes": "128m",
    "spark.sql.autoBroadcastJoinThreshold": "32m",
    # raw event files hold two row groups each; smaller read splits give each its own task
    "spark.sql.files.maxPartitionBytes": "16m",
    # smaller shuffle files: the disk on this machine is the tightest limit
    "spark.io.compression.codec": "zstd",
    # a month kept in memory is built twice as fast unpacked, and still fits (measured)
    "spark.sql.inMemoryColumnarStorage.compressed": "false",
}

# always the same: the container is the whole cluster (4 cpus) and all times are utc
FIXED = {
    "spark.master": "local[4]",
    "spark.sql.session.timeZone": "UTC",
    # delete finished shuffle files often; the disk on this machine is small
    "spark.cleaner.periodicGC.interval": "1min",
}


def get_spark(app_name: str) -> SparkSession:
    """start spark with the tuned settings unless spark-submit already set them."""
    submitted = SparkConf()
    builder = SparkSession.builder.appName(app_name)
    for key, value in TUNED.items():
        if not submitted.contains(key):
            builder = builder.config(key, value)
    for key, value in FIXED.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
