"""Package a reproducible worker input, validate its release, and verify handoff."""

import argparse
import csv
import gzip
import hashlib
import json
import os
import re
import subprocess
import sys
import tarfile
import time
from datetime import datetime, timezone
from importlib.metadata import version
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SOURCE_PATTERN = re.compile(r"^On_Time_Reporting_Carrier_On_Time_Performance_.*_(\d{4})_(\d{1,2})\.csv$")
BUNDLE_FILES = ("requirements.txt", "run_pipeline.py", "deploy/aws/worker.sh", "deploy/aws/run_artifacts.py")
CSV_NAMES = ("airline_delay", "delay_reason", "departure_hour", "airport_hotspots", "route_hotspots")
ROUTE_NAMES = ("route_departure_hour.csv", "route_delay_reason.csv")
V2_OUTPUT_PATHS = tuple(f"{name}.csv" for name in CSV_NAMES) + tuple(
    f"route_explorer/{name}" for name in ROUTE_NAMES
)


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def read_json(path):
    with path.open(encoding="utf-8") as stream:
        return json.load(stream)


def write_json(path, document):
    path.write_text(json.dumps(document, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def month_keys(specification):
    def split(value):
        if not re.fullmatch(r"[0-9]{4}-(0[1-9]|1[0-2])", value):
            raise ValueError(f"Invalid reporting period {value!r}. Use YYYY-MM.")
        year, month = map(int, value.split("-"))
        if year < 1900:
            raise ValueError(f"Invalid reporting year in {value!r}.")
        return year, month

    if ":" in specification:
        first, last = map(split, specification.split(":"))
        begin, end = first[0] * 12 + first[1] - 1, last[0] * 12 + last[1] - 1
        if begin > end:
            raise ValueError("The expected month range is reversed.")
        return [f"{index // 12:04d}-{index % 12 + 1:02d}" for index in range(begin, end + 1)]

    keys = sorted(specification.split(","))
    for key in keys:
        split(key)
    if len(keys) != len(set(keys)):
        raise ValueError("The expected month list contains duplicates.")
    return keys


def select_sources(raw_dir, periods):
    by_period = {}
    for path in sorted(raw_dir.glob("*.csv")):
        filename_match = SOURCE_PATTERN.fullmatch(path.name)
        if not filename_match:
            continue
        year, month = map(int, filename_match.groups())
        period = f"{year:04d}-{month:02d}"
        if period not in periods:
            continue
        if period in by_period:
            raise ValueError(f"Multiple monthly source files for {period}. Inspect {raw_dir}.")
        by_period[period] = path
    missing = sorted(set(periods) - by_period.keys())
    if missing:
        raise ValueError(f"Missing requested source months in {raw_dir}: {', '.join(missing)}.")
    return by_period


def gzip_source(source, destination):
    digest = hashlib.sha256()
    bytes_read = 0
    initial = source.stat()
    with source.open("rb") as stream, destination.open("wb") as sink:
        with gzip.GzipFile(filename="", mode="wb", compresslevel=1, fileobj=sink, mtime=0) as archive:
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                bytes_read += len(block)
                digest.update(block)
                archive.write(block)
    final = source.stat()
    if (bytes_read, initial.st_ino, initial.st_mtime_ns) != (final.st_size, final.st_ino, final.st_mtime_ns):
        raise ValueError(f"{source.name} changed while it was being staged.")
    return bytes_read, digest.hexdigest()


def archive_code(code):
    files = [ROOT / name for name in BUNDLE_FILES]
    files += sorted(file for folder in ("src", "dashboard") for file in (ROOT / folder).rglob("*.py"))
    with code.open("wb") as sink, gzip.GzipFile(filename="", mode="wb", fileobj=sink, mtime=0) as zipped:
        with tarfile.open(fileobj=zipped, mode="w") as archive:
            for file in files:
                if file.is_symlink():
                    raise ValueError(f"Cannot package a linked code file: {file.relative_to(ROOT)}.")
                entry = archive.gettarinfo(str(file), arcname=str(file.relative_to(ROOT)))
                entry.uid = entry.gid = entry.mtime = 0
                entry.uname = entry.gname = ""
                entry.mode = 0o644
                with file.open("rb") as stream:
                    archive.addfile(entry, stream)

    git_commit = None
    try:
        git_commit = subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=ROOT, stderr=subprocess.DEVNULL, text=True,
        ).strip()
    except (OSError, subprocess.CalledProcessError):
        pass
    return sha256(code), git_commit


def prepare(destination, raw_dir, run_id, expected_periods):
    periods = month_keys(expected_periods)
    sources = select_sources(raw_dir, periods)
    raw_archives = destination / "raw"
    raw_archives.mkdir()
    input_items = []
    for period, source in sorted(sources.items()):
        file_size, checksum = gzip_source(source, raw_archives / f"{source.name}.gz")
        input_items.append({"name": source.name, "period": period, "bytes": file_size, "sha256": checksum})

    digest, git_commit = archive_code(destination / "code.tar.gz")
    write_json(destination / "manifest.json", {
        "schema_version": 1,
        "run_id": run_id,
        "created_at": utc_now(),
        "periods": periods,
        "input_files": input_items,
        "code_sha256": digest,
        "project_git_commit": git_commit,
    })


def read_inputs(manifest_path, run_id):
    manifest = read_json(manifest_path)
    if manifest.get("schema_version") not in (1, 2) or manifest.get("run_id") != run_id:
        raise ValueError("The input manifest schema or run ID does not match the worker.")
    files = manifest["input_files"]
    if not files or manifest["periods"] != sorted({file["period"] for file in files}):
        raise ValueError("The input manifest has inconsistent reporting coverage.")
    for file in files:
        match = SOURCE_PATTERN.fullmatch(file["name"])
        if not match or Path(file["name"]).name != file["name"]:
            raise ValueError("The input manifest contains an invalid source filename.")
        year, month = map(int, match.groups())
        if f"{year:04d}-{month:02d}" != file["period"]:
            raise ValueError("A source filename disagrees with its manifest period.")
        if manifest["schema_version"] == 2:
            checksum = file.get("sha256", "")
            if not re.fullmatch(r"[a-f0-9]{64}", checksum):
                raise ValueError("The input manifest contains an invalid checksum.")
            expected_key = f'raw/year={year:04d}/month={month:02d}/{checksum}/{file["name"]}.gz'
            if file.get("object_key") != expected_key:
                raise ValueError("The input manifest contains an unexpected raw object path.")
    if len(files) != len(manifest["periods"]):
        raise ValueError("Exactly one source file is required per listed month.")
    return manifest


def verify_inputs(manifest_path, run_id, raw_dir):
    manifest = read_inputs(manifest_path, run_id)
    expected = {file["name"]: (file["bytes"], file["sha256"]) for file in manifest["input_files"]}
    actual = {path.name: (path.stat().st_size, sha256(path)) for path in raw_dir.glob("*.csv")}
    if actual != expected:
        raise ValueError("The worker source files do not match the staged source checksums and sizes.")


def snapshot(manifest_path, summary_path, run_id, started, pipeline_seconds, worker_ami):
    from dashboard.data import read_table, reconcile_tables
    from src.contracts import COUNT_COLUMNS
    from src.session import start_spark

    manifest = read_inputs(manifest_path, run_id)
    output_dir = ROOT / "output"
    tables = {name: read_table(output_dir / f"{name}.csv", name) for name in CSV_NAMES}
    reconcile_tables(tables)
    airlines = tables["airline_delay"]
    by_period = {}
    for (year, month), group in airlines.groupby(["Year", "Month"]):
        by_period[f"{int(year):04d}-{int(month):02d}"] = {
            field: int(group[field].sum()) for field in COUNT_COLUMNS
        }
    if sorted(by_period) != manifest["periods"]:
        raise ValueError("The Gold output periods do not match the staged coverage.")

    spark = start_spark()
    try:
        quality = spark.read.format("delta").load(str(ROOT / "data" / "silver" / "quality_report"))
        qa_rows = quality.collect()
    finally:
        spark.stop()

    staged_files = {file["name"]: file for file in manifest["input_files"]}
    source_audit = {}
    for row in qa_rows:
        source = staged_files.get(row.source_file)
        period = f"{row.source_year:04d}-{row.source_month:02d}"
        if source is None or period != source["period"] or source["sha256"] != row.source_checksum:
            raise ValueError("The Silver quality report does not match the staged source manifest.")
        if (
            row.bronze_rows != row.silver_rows + row.quarantined_rows
            or by_period[period]["scheduled_flights"] != row.silver_rows
        ):
            raise ValueError(f"Bronze, Silver and Gold flight counts disagree for {period}.")
        source_audit[row.source_file] = {
            "bronze_rows": row.bronze_rows, "silver_rows": row.silver_rows,
            "quarantined_rows": row.quarantined_rows, "duplicate_candidates": row.duplicate_candidate,
            "bts_late_flag_disagreements": row.arrdel15_disagreement,
        }
    if source_audit.keys() != staged_files.keys():
        raise ValueError("The Silver report has incomplete source-file coverage.")

    outputs = {}
    for name, frame in tables.items():
        filename = f"{name}.csv"
        path = output_dir / filename
        outputs[filename] = {"rows": len(frame), "sha256": sha256(path), "bytes": path.stat().st_size}
    java = subprocess.run(["java", "-version"], check=True, capture_output=True, text=True)
    write_json(summary_path, {
        **manifest,
        "status": "succeeded",
        "environment": "aws-ec2",
        "worker_instance_type": "m7i-flex.large",
        "worker_ami": worker_ami,
        "aws_region": os.environ.get("AWS_DEFAULT_REGION"),
        "started_at": datetime.fromtimestamp(started, timezone.utc).isoformat(),
        "finished_at": utc_now(),
        "pipeline_seconds": pipeline_seconds,
        "worker_elapsed_seconds": int(time.time()) - started,
        "runtime_versions": {
            "python": sys.version.split()[0], "java": (java.stderr or java.stdout).splitlines()[0],
            **{package: version(package) for package in ("pyspark", "delta-spark", "pandas")},
        },
        "source_audit": source_audit,
        "flight_counts_by_period": by_period,
        "outputs": outputs,
    })


def cloud_release(manifest_path, pipeline_result, output_dir, summary_path, run_id, started, worker_ami):
    from dashboard.data import read_table, reconcile_tables
    from src.contracts import COUNT_COLUMNS

    manifest = read_inputs(manifest_path, run_id)
    result = read_json(pipeline_result)
    if result.get("status") not in ("SUCCEEDED", "UNCHANGED"):
        raise ValueError("The incremental pipeline has no successful processing result.")
    active_sources = result["processed_sources"]
    sources_by_period = {f'{source["year"]:04d}-{source["month"]:02d}': source for source in active_sources}
    if len(sources_by_period) != len(active_sources):
        raise ValueError("The pipeline output repeats an active source month.")
    for entry in manifest["input_files"]:
        active = sources_by_period.get(entry["period"], {})
        if active.get("sha256") != entry["sha256"] or active.get("bytes") != entry["bytes"]:
            raise ValueError(f"Processed checksum or source size differs for {entry['period']}.")

    tables = {name: read_table(output_dir / f"{name}.csv", name) for name in CSV_NAMES}
    reconcile_tables(tables)
    by_period = {}
    for (year, month), rows in tables["airline_delay"].groupby(["Year", "Month"]):
        period = f"{year:04d}-{month:02d}"
        counts = {key: int(rows[key].sum()) for key in COUNT_COLUMNS}
        source = sources_by_period.get(period, {})
        if (
            counts["scheduled_flights"] != source.get("silver_rows")
            or source.get("bronze_rows") != source["silver_rows"] + source["quarantined_rows"]
        ):
            raise ValueError(f"Bronze, Silver and Gold counts disagree for {period}.")
        by_period[period] = counts
    if set(by_period) != set(sources_by_period):
        raise ValueError("The exported flight metrics omit processed months.")

    outputs = {}
    for name in V2_OUTPUT_PATHS:
        path = output_dir / name
        if name.startswith("route_explorer/"):
            with path.open(newline="", encoding="utf-8") as stream:
                reader = csv.DictReader(stream)
                if not {"Year", "Month", "airline_code", "origin", "destination"}.issubset(reader.fieldnames or []):
                    raise ValueError(f"Route Explorer output has an unexpected header: {name}")
                seen = set()
                count = 0
                for row in reader:
                    seen.add(f'{int(row["Year"]):04d}-{int(row["Month"]):02d}')
                    count += 1
            if not count or seen != set(by_period):
                raise ValueError(f"Route Explorer output has incomplete reporting coverage: {name}")
        else:
            count = len(tables[path.stem])
        outputs[name] = {"rows": count, "sha256": sha256(path), "bytes": path.stat().st_size}
    java = subprocess.run(["java", "-version"], check=True, capture_output=True, text=True)
    write_json(summary_path, {
        **manifest,
        "run_id": run_id,
        "status": "succeeded",
        "environment": "aws-ec2",
        "worker_instance_type": "m7i-flex.large",
        "worker_ami": worker_ami,
        "aws_region": os.environ.get("AWS_DEFAULT_REGION"),
        "started_at": datetime.fromtimestamp(started, timezone.utc).isoformat(),
        "finished_at": utc_now(),
        "pipeline_seconds": result["elapsed_seconds"],
        "worker_elapsed_seconds": int(time.time()) - started,
        "runtime_versions": {
            "python": sys.version.split()[0], "java": (java.stderr or java.stdout).splitlines()[0],
            **{package: version(package) for package in ("pyspark", "delta-spark", "pandas")},
        },
        "periods": sorted(by_period),
        "changed_periods": result["changed_periods"],
        "records_processed": result["records_processed"],
        "processed_sources": active_sources,
        "table_versions": result["table_versions"],
        "flight_counts_by_period": by_period,
        "outputs": outputs,
    })


def verify_log(directory, summary):
    log = directory / "run.log.gz"
    expected = summary["run_log"]
    if sha256(log) != expected["sha256"] or log.stat().st_size != expected["bytes"]:
        raise ValueError("The compressed run log does not match the completion marker.")


def verify_release(directory):
    summary = read_json(directory / "run.json")
    outputs = summary.get("outputs", {})
    expected_paths = set(V2_OUTPUT_PATHS) if summary.get("schema_version") == 2 else {f"{name}.csv" for name in CSV_NAMES}
    if summary.get("status") != "succeeded" or set(outputs) != expected_paths:
        raise ValueError("The batch did not publish all required analytical files.")
    verify_log(directory, summary)
    for filename, expected in outputs.items():
        path = directory / filename
        if sha256(path) != expected["sha256"] or path.stat().st_size != expected["bytes"]:
            raise ValueError(f"{filename} does not match the published checksum and size.")
        with path.open(newline="", encoding="utf-8") as stream:
            observed_rows = sum(1 for _ in csv.reader(stream)) - 1
        if observed_rows != expected["rows"]:
            raise ValueError(f"{filename} does not match the published row count.")


def cleanup_inventory(inventory_dir, bucket, account, run_id):
    versions = read_json(inventory_dir / "versions.json")
    versions = [*versions.get("Versions", []), *versions.get("DeleteMarkers", [])]
    uploads = read_json(inventory_dir / "uploads.json").get("Uploads", [])
    prefix = f"runs/{run_id}/"
    if any(not record["Key"].startswith(prefix) for record in [*versions, *uploads]):
        raise ValueError("The bucket has data outside this run's prefix. Cleanup will not proceed.")
    for index in range(0, len(versions), 1000):
        batch = [{"Key": item["Key"], "VersionId": item["VersionId"]} for item in versions[index:index + 1000]]
        write_json(inventory_dir / f"delete-{index:05d}.json", {"Objects": batch, "Quiet": True})
    for index, pending in enumerate(uploads):
        write_json(inventory_dir / f"abort-{index:05d}.json", {
            "Bucket": bucket, "ExpectedBucketOwner": account,
            "Key": pending["Key"], "UploadId": pending["UploadId"],
        })


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    prepare_command = commands.add_parser("prepare")
    prepare_command.add_argument("destination", type=Path)
    prepare_command.add_argument("raw_dir", type=Path)
    prepare_command.add_argument("run_id")
    prepare_command.add_argument("periods")
    for command in ("inputs", "verify-input"):
        child = commands.add_parser(command)
        child.add_argument("manifest", type=Path)
        child.add_argument("run_id")
        if command == "verify-input":
            child.add_argument("raw_dir", type=Path)
    finish = commands.add_parser("snapshot")
    finish.add_argument("manifest", type=Path)
    finish.add_argument("summary", type=Path)
    finish.add_argument("run_id")
    finish.add_argument("started", type=int)
    finish.add_argument("pipeline_seconds", type=int)
    finish.add_argument("worker_ami")
    cloud = commands.add_parser("cloud-release")
    cloud.add_argument("manifest", type=Path)
    cloud.add_argument("pipeline_result", type=Path)
    cloud.add_argument("output_dir", type=Path)
    cloud.add_argument("summary", type=Path)
    cloud.add_argument("run_id")
    cloud.add_argument("started", type=int)
    cloud.add_argument("worker_ami")
    commands.add_parser("verify-release").add_argument("directory", type=Path)
    commands.add_parser("verify-log").add_argument("directory", type=Path)
    cleanup = commands.add_parser("cleanup-inventory")
    cleanup.add_argument("inventory_dir", type=Path)
    cleanup.add_argument("bucket")
    cleanup.add_argument("account")
    cleanup.add_argument("run_id")
    args = parser.parse_args()

    try:
        if args.command == "prepare":
            prepare(args.destination, args.raw_dir, args.run_id, args.periods)
        elif args.command == "inputs":
            for entry in read_inputs(args.manifest, args.run_id)["input_files"]:
                print(entry["name"])
        elif args.command == "verify-input":
            verify_inputs(args.manifest, args.run_id, args.raw_dir)
        elif args.command == "snapshot":
            snapshot(args.manifest, args.summary, args.run_id, args.started, args.pipeline_seconds, args.worker_ami)
        elif args.command == "cloud-release":
            cloud_release(args.manifest, args.pipeline_result, args.output_dir, args.summary, args.run_id,
                          args.started, args.worker_ami)
        elif args.command == "verify-release":
            verify_release(args.directory)
        elif args.command == "verify-log":
            verify_log(args.directory, read_json(args.directory / "run.json"))
        else:
            cleanup_inventory(args.inventory_dir, args.bucket, args.account, args.run_id)
    except (OSError, ValueError, KeyError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"{error}\n")


if __name__ == "__main__":
    main()
