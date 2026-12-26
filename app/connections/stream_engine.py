"""The stream engine both streaming services run on (Spark, inside this process): memory, time zone, packages."""

from __future__ import annotations

import os

import pyspark
from pyspark.sql import SparkSession

SPARK_PACKAGES = ",".join(f"org.apache.spark:{name}_2.13:{pyspark.__version__}"
                          for name in ("spark-sql-kafka-0-10", "spark-avro"))


def spark_session(app_name: str) -> SparkSession:
    os.environ.pop("SPARK_HOME", None)  # use the pinned pyspark's own Spark, not a machine-wide install's jars
    return (SparkSession.builder.master("local[*]").appName(app_name)
            .config("spark.jars.packages", SPARK_PACKAGES)
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.driver.memory", "2g")
            .config("spark.ui.showConsoleProgress", "false")  # the progress bar overwrites the batch log lines
            .getOrCreate())
