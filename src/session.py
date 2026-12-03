"""Create the local Spark session with Delta Lake enabled."""

import os
import sys

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from src.contracts import ROOT
from src.storage import HADOOP_AWS_PACKAGE, S3_LOG_STORE, S3_ROLE_CREDENTIALS


def start_spark(*, s3=False):
    builder = (
        SparkSession.builder.appName("Flight Delay Analytics")
        .master("local[2]")
        .config("spark.driver.memory", os.getenv("FLIGHT_SPARK_DRIVER_MEMORY", "3g" if s3 else "1280m"))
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
    if s3:
        builder = (
            builder.config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            .config("spark.hadoop.fs.s3a.aws.credentials.provider", S3_ROLE_CREDENTIALS)
            .config(
                "spark.hadoop.fs.s3a.endpoint.region",
                os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION", "ap-south-1"),
            )
            .config("spark.delta.logStore.s3a.impl", S3_LOG_STORE)
        )
    # Use the Spark distribution paired with Delta in the project's Python environment.
    # A shell-wide SPARK_HOME may point to different Spark JVM classes.
    external_spark = os.environ.pop("SPARK_HOME", None)
    external_python = os.environ.get("PYSPARK_PYTHON")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    try:
        spark = configure_spark_with_delta_pip(
            builder, extra_packages=[HADOOP_AWS_PACKAGE] if s3 else None,
        ).getOrCreate()
        if s3:
            hadoop_version = spark.sparkContext._jvm.org.apache.hadoop.util.VersionInfo.getVersion()
            if hadoop_version != HADOOP_AWS_PACKAGE.rsplit(":", 1)[1]:
                spark.stop()
                raise ValueError(f"S3A requires Hadoop {HADOOP_AWS_PACKAGE.rsplit(':', 1)[1]}, found {hadoop_version}.")
    finally:
        if external_spark is not None:
            os.environ["SPARK_HOME"] = external_spark
        if external_python is None:
            os.environ.pop("PYSPARK_PYTHON")
        else:
            os.environ["PYSPARK_PYTHON"] = external_python
    spark.sparkContext.setLogLevel("WARN")
    return spark
