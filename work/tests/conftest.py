"""A small local Spark session shared by every test, with Iceberg in a throwaway folder."""

from collections.abc import Iterator
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

# The lab image already holds the Iceberg jar; anywhere else Spark downloads it once
LAB_JAR = Path("/opt/iceberg/iceberg-spark-runtime-4.1_2.13-1.11.0.jar")
ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0"
WAREHOUSE_KEY = "spark.sql.catalog.lake.warehouse"


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> Iterator[SparkSession]:
    """Start Spark once for all tests, on two threads, in UTC."""
    warehouse = str(tmp_path_factory.mktemp("warehouse"))
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.eventLog.enabled", "false")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        # The lab's catalog name, so the code runs unchanged, but in a temporary folder
        .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lake.type", "hadoop")
        .config(WAREHOUSE_KEY, warehouse)
    )
    if LAB_JAR.exists():
        builder = builder.config("spark.jars", str(LAB_JAR))
    else:
        builder = builder.config("spark.jars.packages", ICEBERG_PACKAGE)
    session = builder.getOrCreate()
    # Inside the lab container the real lake is mounted: never let a test write to it
    if session.conf.get(WAREHOUSE_KEY) != warehouse:
        session.stop()
        pytest.exit("the tests are not using the temporary warehouse; stopped", returncode=1)
    yield session
    session.stop()
