"""Central V2 lakehouse locations and month-scoped Delta transactions."""

from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

from delta.tables import DeltaTable

from src.contracts import ROOT

DEFAULT_LAKEHOUSE = ROOT / "data" / "lakehouse"
HADOOP_AWS_PACKAGE = "org.apache.hadoop:hadoop-aws:3.5.0"
S3_LOG_STORE = "io.delta.storage.S3SingleDriverLogStore"
S3_ROLE_CREDENTIALS = "org.apache.hadoop.fs.s3a.auth.IAMInstanceCredentialsProvider"
SOURCE_PARTITIONS = ("source_year", "source_month")
REPORTING_PARTITIONS = ("Year", "Month")


@dataclass(frozen=True)
class Lakehouse:
    root: str | Path

    def __post_init__(self):
        value = str(self.root)
        if "://" not in value:
            object.__setattr__(self, "root", Path(value).expanduser().resolve())
            return
        parsed = urlsplit(value)
        if (
            parsed.scheme not in ("s3", "s3a") or not parsed.netloc or parsed.query
            or parsed.fragment or parsed.username or ":" in parsed.netloc
            or any(part in (".", "..") for part in parsed.path.split("/"))
        ):
            raise ValueError("Lakehouse must be a local path or an S3 bucket and optional prefix.")
        object.__setattr__(self, "root", f"s3a://{parsed.netloc}{parsed.path.rstrip('/')}")

    @property
    def is_s3(self):
        return isinstance(self.root, str)

    def table(self, name):
        return f"{self.root}/{name}"


def month_predicate(periods, columns):
    year_column, month_column = columns
    checked = sorted(set(periods))
    if not checked or any(
        type(year) is not int or type(month) is not int or not 1900 <= year <= 9999 or not 1 <= month <= 12
        for year, month in checked
    ):
        raise ValueError("Select one or more valid reporting months before writing a Delta table.")
    return " OR ".join(
        f"({year_column} = {year} AND {month_column} = {month})" for year, month in checked
    )


def versioned_delta(spark, path, version=None):
    reader = spark.read.format("delta")
    if version is not None:
        reader = reader.option("versionAsOf", version)
    return reader.load(str(path))


def table_version(spark, path):
    return DeltaTable.forPath(spark, str(path)).history(1).select("version").first()["version"]


def replace_months(spark, frame, path, periods, partition_columns, *, max_files, merge_schema=False):
    """Create a partitioned table or atomically replace just the named months."""
    predicate = month_predicate(periods, partition_columns)
    writer = frame.coalesce(max_files).write.format("delta")
    if DeltaTable.isDeltaTable(spark, str(path)):
        delta = DeltaTable.forPath(spark, str(path))
        existing = tuple(delta.detail().select("partitionColumns").first()["partitionColumns"])
        if existing != partition_columns:
            raise ValueError(f"{path} has V1 or unexpected partitions. Migrate into a separate V2 lakehouse.")
        writer = writer.mode("overwrite").option("replaceWhere", predicate)
        if merge_schema:
            writer = writer.option("mergeSchema", True)
    else:
        # Delta enforces replaceWhere on existing tables. Check initial writes too.
        if frame.where(f"NOT ({predicate})").take(1):
            raise ValueError(f"Initial Delta write contains rows outside its requested reporting months at {path}.")
        writer = writer.mode("errorifexists").partitionBy(*partition_columns)
    writer.save(str(path))
    return versioned_delta(spark, path).where(predicate).select(*frame.columns)
