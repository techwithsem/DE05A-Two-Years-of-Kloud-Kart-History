"""builds the one spark session each job uses."""

from pyspark.sql import SparkSession

# settings chosen from measured runs (see docs/runtime_report.md). they are applied once
# spark has started, and only where spark-submit was given no value, so a tuning run can
# try another value with --conf and no code change.
TUNED = {
    "spark.sql.shuffle.partitions": "64",
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.coalescePartitions.enabled": "true",
    "spark.sql.adaptive.skewJoin.enabled": "true",
    "spark.sql.adaptive.advisoryPartitionSizeInBytes": "128m",
    "spark.sql.autoBroadcastJoinThreshold": "32m",
    # raw event files hold two row groups each; smaller read splits give each its own task
    "spark.sql.files.maxPartitionBytes": "16m",
    # a month kept in memory is built twice as fast unpacked, and still fits (measured)
    "spark.sql.inMemoryColumnarStorage.compressed": "false",
}

# always the same, and set as spark starts: the container is the whole cluster (4 cpus)
# and all times are utc
FIXED = {
    "spark.master": "local[4]",
    "spark.sql.session.timeZone": "UTC",
    # delete finished shuffle files often; the disk on this machine is small
    "spark.cleaner.periodicGC.interval": "1min",
    # smaller shuffle files: the disk on this machine is the tightest limit.
    # spark reads this one only while it starts, so it cannot be changed afterwards
    "spark.io.compression.codec": "zstd",
}


def get_spark(app_name: str) -> SparkSession:
    """start spark, then apply each tuned setting that spark-submit was not given."""
    builder = SparkSession.builder.appName(app_name)
    for key, value in FIXED.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    # what spark started with: spark-defaults.conf, the --conf values and FIXED
    started_with = spark.sparkContext.getConf()
    for key, value in TUNED.items():
        if not started_with.contains(key):
            spark.conf.set(key, value)
    spark.sparkContext.setLogLevel("WARN")
    return spark
