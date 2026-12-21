"""Tests for the job session: tuned settings apply unless spark-submit was given others."""

import os
import subprocess
import sys
from pathlib import Path

JOBS = Path(__file__).resolve().parents[1] / "jobs"
# Starts Spark the way a job does, then prints the settings it ended up with
SHOW_SETTINGS = """
from kloudkart.session import get_spark
spark = get_spark("session test")
print(
    spark.conf.get("spark.sql.shuffle.partitions"),
    spark.conf.get("spark.sql.session.timeZone"),
    spark.sparkContext.getConf().get("spark.io.compression.codec"),
)
spark.stop()
"""


def settings_of_a_job(submit_args: str = "") -> str:
    """Shuffle partitions, time zone and shuffle codec of a job given these arguments."""
    env = os.environ | {
        "PYTHONPATH": os.pathsep.join(filter(None, [str(JOBS), os.environ.get("PYTHONPATH")])),
        # A fresh Spark reads these as if they were given to spark-submit;
        # no event log and no web page, so a test run leaves nothing behind
        "PYSPARK_SUBMIT_ARGS": (
            "--conf spark.eventLog.enabled=false --conf spark.ui.enabled=false "
            f"{submit_args} pyspark-shell"
        ),
    }
    done = subprocess.run(
        [sys.executable, "-c", SHOW_SETTINGS],
        env=env,
        capture_output=True,
        text=True,
        check=True,
        timeout=600,
    )
    return done.stdout.strip().splitlines()[-1]


def test_a_job_gets_the_tuned_settings() -> None:
    """Without arguments a job runs with the measured settings, in UTC."""
    assert settings_of_a_job() == "64 UTC zstd"


def test_a_setting_given_to_spark_submit_wins() -> None:
    """A tuning run can try another value without changing the code."""
    assert settings_of_a_job("--conf spark.sql.shuffle.partitions=7") == "7 UTC zstd"
