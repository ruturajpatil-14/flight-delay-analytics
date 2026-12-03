"""Ingest a versioned and auditable snapshot of the BTS CSVs."""

import csv
import hashlib
import json
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from delta.tables import DeltaTable
from py4j.protocol import Py4JJavaError
from pyspark.errors import PySparkException
from pyspark.sql import functions as F, types as T

from src.contracts import CAUSES
from src.ingestion.schema import BTS_SOURCE_COLUMNS

REQUIRED = (
    "Year", "Month", "DayOfWeek", "FlightDate", "Reporting_Airline",
    "Flight_Number_Reporting_Airline", "Tail_Number", "Origin", "OriginCityName",
    "Dest", "DestCityName", "CRSDepTime", "Cancelled", "Diverted", "ArrDelay",
    "ArrDel15", *(source for source, _, _ in CAUSES),
)
METADATA = ("source_file", "source_year", "source_month", "source_checksum", "ingested_at", "ingestion_run_id")
STANDARD_FILENAME = re.compile(
    r"On_Time_Reporting_Carrier_On_Time_Performance_.*_(\d{4})_(\d{1,2})\.csv", re.IGNORECASE,
)
AUDIT_SCHEMA = T.StructType([
    T.StructField("source_file", T.StringType(), False),
    T.StructField("source_year", T.IntegerType()),
    T.StructField("source_month", T.IntegerType()),
    T.StructField("source_checksum", T.StringType()),
    T.StructField("row_count", T.LongType()),
    T.StructField("status", T.StringType(), False),
    T.StructField("detail", T.StringType()),
    T.StructField("ingestion_run_id", T.StringType(), False),
    T.StructField("logged_at", T.TimestampType(), False),
    T.StructField("bronze_version", T.LongType()),
])


@dataclass(frozen=True)
class Source:
    path: Path
    header: tuple[str, ...]
    year: int
    month: int
    checksum: str
    row_count: int
    multiline: bool
    notes: str
    fingerprint: tuple[int, ...]

    def identity(self):
        return {
            "source_file": self.path.name,
            "source_year": self.year,
            "source_month": self.month,
            "source_checksum": self.checksum,
            "row_count": self.row_count,
        }


def file_fingerprint(path):
    stat = path.stat()
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


def validate_header(path, header):
    missing = sorted(set(REQUIRED) - set(header))
    if missing:
        raise ValueError(f"{path.name} is missing required columns: {', '.join(missing)}.")
    names = [name for name in header if name]
    if len(names) != len({name.casefold() for name in names}):
        raise ValueError(f"{path.name} contains duplicate column names.")
    if "" in header[:-1]:
        raise ValueError(f"{path.name} contains an unnamed non-trailing column.")
    if set(METADATA).intersection(name.casefold() for name in names):
        raise ValueError(f"{path.name} contains a reserved Bronze metadata name.")
    if any(not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", name) for name in names):
        raise ValueError(f"{path.name} has a header outside the supported BTS field naming convention.")


def reporting_period(path, periods):
    filename_period = STANDARD_FILENAME.fullmatch(path.name)
    if filename_period:
        year, month = map(int, filename_period.groups())
        if not (1900 <= year <= 9999 and 1 <= month <= 12):
            raise ValueError(f"{path.name} has an invalid reporting period in its filename.")
        if periods and (year, month) not in periods:
            raise ValueError(f"{path.name} names {year}-{month:02d}, but its valid rows report {sorted(periods)}.")
        return year, month
    if len(periods) != 1:
        raise ValueError(f"{path.name} must identify one reporting month. Found {sorted(periods)}.")
    return next(iter(periods))


def inspect_source(path, *, strict_period=False):
    """Check structure and hash the exact source bytes in one streaming pass."""
    digest = hashlib.sha256()
    fingerprint = file_fingerprint(path)
    periods = set()
    count = 0
    multiline = False

    def decoded_lines(stream):
        for index, line in enumerate(stream):
            digest.update(line)
            yield line.decode("utf-8-sig" if index == 0 else "utf-8")

    try:
        with path.open("rb") as stream:
            rows = csv.reader(decoded_lines(stream), strict=True)
            header = next(rows, [])
            validate_header(path, header)
            year_index, month_index = header.index("Year"), header.index("Month")
            trailing_column = header[-1] == ""
            last_line = rows.line_num
            for row in rows:
                if len(row) != len(header) or (trailing_column and row[-1]):
                    raise ValueError(
                        f"Cannot read BTS CSV {path.name} at line {rows.line_num}. "
                        f"Expected {len(header)} fields and an empty trailing field if present."
                    )
                count += 1
                multiline |= rows.line_num > last_line + 1
                last_line = rows.line_num
                raw_year, raw_month = row[year_index].strip(), row[month_index].strip()
                if (
                    len(raw_year) == 4 and raw_year.isascii() and raw_year.isdecimal()
                    and len(raw_month) <= 2 and raw_month.isascii() and raw_month.isdecimal()
                ):
                    year, month = int(raw_year), int(raw_month)
                    if year >= 1900 and 1 <= month <= 12:
                        periods.add((year, month))
                        if strict_period and len(periods) > 1:
                            raise ValueError(f"{path.name} mixes reporting months at line {rows.line_num}.")
                        continue
                if strict_period:
                    raise ValueError(f"{path.name} has an invalid reporting month at line {rows.line_num}.")
    except (csv.Error, UnicodeError) as error:
        raise ValueError(f"Cannot read BTS CSV {path.name}: {error}.") from None

    if count == 0:
        raise ValueError(f"{path.name} contains no flight rows.")
    if file_fingerprint(path) != fingerprint:
        raise ValueError(f"{path.name} changed during Bronze validation. Restore a stable copy and rerun.")

    year, month = reporting_period(path, periods)
    named = set(header) - {""}
    missing_optional = BTS_SOURCE_COLUMNS - named
    added = named - BTS_SOURCE_COLUMNS
    notes = []
    if missing_optional:
        notes.append(f"missing {len(missing_optional)} optional BTS columns ({', '.join(sorted(missing_optional))})")
    if added:
        notes.append(f"additional source columns retained ({', '.join(sorted(added))})")
    if periods - {(year, month)}:
        notes.append(f"row periods outside {year}-{month:02d} will be checked in Silver")
    return Source(path, tuple(header), year, month, digest.hexdigest(), count, multiline, ". ".join(notes), fingerprint)


def read_bronze_sources(spark, sources, run_id):
    frames = []
    for source in sources:
        schema = T.StructType([T.StructField(name, T.StringType()) for name in source.header])
        frame = (
            spark.read.schema(schema).option("header", True)
            .option("mode", "FAILFAST")
            .option("escape", '"')
            .option("unescapedQuoteHandling", "RAISE_ERROR")
            .option("ignoreLeadingWhiteSpace", False)
            .option("ignoreTrailingWhiteSpace", False)
            .option("multiLine", source.multiline)
            .csv(str(source.path))
            .select(*(name for name in source.header if name))
            .withColumns({
                "source_file": F.lit(source.path.name),
                "source_year": F.lit(source.year),
                "source_month": F.lit(source.month),
                "source_checksum": F.lit(source.checksum),
                "ingested_at": F.current_timestamp(),
                "ingestion_run_id": F.lit(run_id),
            })
        )
        frames.append(frame)
    snapshot = frames[0]
    for frame in frames[1:]:
        snapshot = snapshot.unionByName(frame, allowMissingColumns=True)
    for source in sources:
        if file_fingerprint(source.path) != source.fingerprint:
            raise ValueError(f"{source.path.name} changed before Bronze ingestion. Restore a stable copy and rerun.")
    return snapshot


def write_snapshot(spark, sources, destination, run_id, manifest):
    snapshot = read_bronze_sources(spark, sources, run_id)
    (
        snapshot.write.format("delta").mode("overwrite")
        .option("overwriteSchema", True)
        .option("userMetadata", manifest)
        .save(str(destination))
    )


def latest_commit(spark, destination):
    if not DeltaTable.isDeltaTable(spark, str(destination)):
        return None
    return DeltaTable.forPath(spark, str(destination)).history(1).select("version", "userMetadata").first()


def verify_snapshot(snapshot, sources):
    actual = snapshot.groupBy("source_file", "source_year", "source_month", "source_checksum").agg(
        F.count("*").alias("row_count"),
        F.count("ingested_at").alias("ingested_rows"),
        F.count("ingestion_run_id").alias("identified_rows"),
    ).collect()
    identities = {
        row["source_file"]: {key: row[key] for key in sources[0].identity()}
        for row in actual
        if row["row_count"] == row["ingested_rows"] == row["identified_rows"]
    }
    expected = {source.path.name: source.identity() for source in sources}
    if len(actual) != len(expected) or identities != expected:
        raise ValueError(f"Bronze failed file counts or metadata reconciliation. Expected {expected}, read {identities}.")
    for source in sources:
        if file_fingerprint(source.path) != source.fingerprint:
            raise ValueError(f"{source.path.name} changed during Bronze ingestion. Restore a stable copy and rerun.")


def append_audit(spark, bronze_dir, entries, run_id, version, status, reason=None):
    at = datetime.now(timezone.utc)
    rows = [
        dict(
            entry, status=status, detail=reason or notes or None, ingestion_run_id=run_id,
            logged_at=at, bronze_version=version,
        )
        for entry, notes in entries
    ]
    if rows:
        (
            spark.createDataFrame(rows, schema=AUDIT_SCHEMA).coalesce(1)
            .write.format("delta").mode("append").save(f"{bronze_dir}/ingestion_log")
        )


def build_bronze(spark, raw_dir, bronze_dir, run_id):
    """Build bronze_flights from the current raw directory and return a Delta read."""
    raw_dir, bronze_dir = Path(raw_dir), Path(bronze_dir)
    paths = sorted(path for path in raw_dir.glob("*.csv") if path.is_file())
    if not paths:
        raise ValueError(f"No BTS CSV files found in {raw_dir}. Extract the monthly downloads there.")

    bronze_dir.mkdir(parents=True, exist_ok=True)
    destination = bronze_dir / "flights"
    sources = []
    entries = []
    version = None
    try:
        for path in paths:
            try:
                source = inspect_source(path)
            except (ValueError, OSError):
                failed = {"source_file": path.name, "source_year": None, "source_month": None,
                          "source_checksum": None, "row_count": None}
                try:
                    with path.open("rb") as stream:
                        failed["source_checksum"] = hashlib.file_digest(stream, "sha256").hexdigest()
                except OSError:
                    pass
                entries.append((failed, ""))
                raise
            sources.append(source)
            entries.append((source.identity(), source.notes))

        periods = {}
        for source in sources:
            period = source.year, source.month
            if period in periods:
                raise ValueError(
                    f"Reporting month {source.year}-{source.month:02d} appears in both "
                    f"{periods[period]} and {source.path.name}. Keep one complete CSV per reporting month."
                )
            periods[period] = source.path.name

        manifest = json.dumps({"bronze_schema": 1, "files": [source.identity() for source in sources]}, sort_keys=True)
        commit = latest_commit(spark, destination)
        reuse = commit is not None and commit["userMetadata"] == manifest
        if not reuse:
            write_snapshot(spark, sources, destination, run_id, manifest)
            commit = latest_commit(spark, destination)

        version = commit["version"]
        snapshot = spark.read.format("delta").option("versionAsOf", version).load(str(destination))
        verify_snapshot(snapshot, sources)
    except (OSError, ValueError, PySparkException, Py4JJavaError) as error:
        try:
            append_audit(spark, bronze_dir, entries, run_id, version, "FAILED", str(error).splitlines()[0])
        except (OSError, ValueError, PySparkException, Py4JJavaError) as audit_error:
            error.add_note(f"Could not record the Bronze failure: {str(audit_error).splitlines()[0]}")
        raise

    status = "REUSED" if reuse else "INGESTED"
    append_audit(spark, bronze_dir, entries, run_id, version, status)
    for source in sources:
        print(f"Bronze {status.lower()} {source.path.name}: {source.row_count:,} rows (Delta version {version}).")
        if source.notes:
            print(f"Bronze schema observations for {source.path.name} are recorded in the ingestion log.")
    return snapshot
