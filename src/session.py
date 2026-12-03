"""Create the local Spark session with Delta Lake enabled."""

import os
import sys

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from src.contracts import ROOT


def start_spark():
    builder = (
        SparkSession.builder.appName("Flight Delay Analytics")
        .master("local[2]")
        .config("spark.driver.memory", "1280m")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.hadoop.fs.defaultFS", "file:///")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.files.maxPartitionBytes", 48 * 1024 * 1024)
        .config("spark.sql.csv.parser.columnPruning.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")  # Ingestion timestamps only. Flight HHMM stays local.
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.jars.ivy", str(ROOT / ".spark-deps"))
    )
    # Use the Spark distribution paired with Delta in the project's Python environment.
    # A shell-wide SPARK_HOME may point to different Spark JVM classes.
    external_spark = os.environ.pop("SPARK_HOME", None)
    external_python = os.environ.get("PYSPARK_PYTHON")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    try:
        spark = configure_spark_with_delta_pip(builder).getOrCreate()
    finally:
        if external_spark is not None:
            os.environ["SPARK_HOME"] = external_spark
        if external_python is None:
            os.environ.pop("PYSPARK_PYTHON")
        else:
            os.environ["PYSPARK_PYTHON"] = external_python
    spark.sparkContext.setLogLevel("WARN")
    return spark
