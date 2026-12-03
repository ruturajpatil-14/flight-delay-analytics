"""Validate the five Gold exports and package them for a static Next.js release."""

import argparse
import csv
import hashlib
import json
import math
import os
import re
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from deploy.aws.run_artifacts import verify_release as verify_aws_release
from src.contracts import (
    CAUSE_COLUMNS, CAUSE_COUNT, COUNT_COLUMNS, FLIGHT_COLUMNS, GRAINS, MINUTE_COLUMNS,
    OUTPUT_DIR, PERIOD_AIRLINE, ROOT, SCHEMAS,
)

PUBLIC_DATA = ROOT / "frontend" / "public" / "data"
INTEGER = {"Year", "Month", "departure_hour", CAUSE_COUNT, *COUNT_COLUMNS}
MINUTES = {*MINUTE_COLUMNS, *CAUSE_COLUMNS}
ORIGINS = ("Local Spark", "AWS EC2")


def parse_value(column, value):
    if value == "" and column in {"city", *CAUSE_COLUMNS}:
        return None
    if column in INTEGER:
        return int(value)
    if column in MINUTES:
        number = float(value)
        if not math.isfinite(number):
            raise ValueError(f"{column} must be finite")
        return int(number) if number.is_integer() else number
    if not value.strip():
        raise ValueError(f"{column} must be populated")
    return value


def read_csv(path, name):
    columns = SCHEMAS[name]
    records = []
    with path.open(newline="", encoding="utf-8") as stream:
        reader = csv.reader(stream, strict=True)
        if next(reader, None) != list(columns):
            raise ValueError(f"{path.name} has an unexpected schema")
        for values in reader:
            try:
                if len(values) != len(columns):
                    raise ValueError(f"expected {len(columns)} columns, got {len(values)}")
                records.append([parse_value(col, val) for col, val in zip(columns, values)])
            except ValueError as error:
                raise ValueError(f"{path.name} line {reader.line_num}: {error}") from error
    indexes = [columns.index(key) for key in GRAINS[name]]
    return sorted(records, key=lambda values: tuple(values[i] for i in indexes))


def row_type_ok(column, value):
    if value is None:
        return column in {"city", *CAUSE_COLUMNS}
    if column in INTEGER:
        return type(value) is int and abs(value) < 2**53
    if column in MINUTES:
        return type(value) in (int, float) and math.isfinite(value)
    return isinstance(value, str) and bool(value.strip())


def validate_tables(tables):
    totals = {}
    for name, records in tables.items():
        columns = SCHEMAS[name]
        keys = set()
        rollup = {}
        if not records:
            raise ValueError(f"{name} is empty")
        for values in records:
            if len(values) != len(columns) or not all(
                row_type_ok(column, value) for column, value in zip(columns, values)
            ):
                raise ValueError(f"{name} has a malformed data row")
            row = dict(zip(columns, values))
            grain = tuple(row[key] for key in GRAINS[name])
            if grain in keys or not (1900 <= row["Year"] <= 9999 and 1 <= row["Month"] <= 12):
                raise ValueError(f"{name} has an invalid or repeated group: {grain}")
            keys.add(grain)
            period_airline = tuple(row[key] for key in PERIOD_AIRLINE)
            if name == "delay_reason":
                count = row[CAUSE_COUNT]
                minutes = [row[col] for col in CAUSE_COLUMNS if row[col] is not None]
                if count < 0 or any(value < 0 for value in minutes) or bool(count) != bool(minutes):
                    raise ValueError(f"{name} has invalid reported causes: {grain}")
                rollup[period_airline] = (count,)
                continue

            scheduled, completed, cancelled, diverted, late, severe = (row[col] for col in COUNT_COLUMNS)
            if (
                scheduled <= 0 or not 0 <= severe <= late <= completed <= scheduled
                or not 0 <= cancelled <= scheduled or not 0 <= diverted <= scheduled
                or completed + max(cancelled, diverted) > scheduled
                or row["late_arrival_delay_minutes"] < 15 * late
            ):
                raise ValueError(f"{name} has invalid flight totals: {grain}")
            if name == "departure_hour" and not -1 <= row["departure_hour"] <= 23:
                raise ValueError(f"{name} has an invalid departure hour: {grain}")

            rollup_key = period_airline
            if name == "airport_hotspots":
                role = row["airport_role"]
                if role not in {"origin", "destination"}:
                    raise ValueError(f"{name} has an invalid airport role: {role}")
                rollup_key = (role, *period_airline)
            previous = rollup.get(rollup_key, (0,) * len(FLIGHT_COLUMNS))
            rollup[rollup_key] = tuple(a + row[col] for a, col in zip(previous, FLIGHT_COLUMNS))
        totals[name] = rollup

    reference = totals["airline_delay"]
    for group, values in totals["delay_reason"].items():
        if group not in reference or values[0] > reference[group][0]:
            raise ValueError(f"delay_reason disagrees with airline flight counts: {group}")
    if totals["delay_reason"].keys() != reference.keys():
        raise ValueError("delay_reason disagrees with the reporting periods or airlines")

    for label, groups in (
        ("departure_hour", totals["departure_hour"]),
        ("route_hotspots", totals["route_hotspots"]),
        *(
            (f"airport_hotspots ({role})", {
                key[1:]: values for key, values in totals["airport_hotspots"].items() if key[0] == role
            })
            for role in ("origin", "destination")
        ),
    ):
        if groups.keys() != reference.keys():
            raise ValueError(f"{label} disagrees with the airline reporting periods or airlines")
        for key, values in groups.items():
            before = reference[key]
            counts = len(COUNT_COLUMNS)
            if values[:counts] != before[:counts] or not all(
                math.isclose(a, b, rel_tol=1e-10, abs_tol=1e-8)
                for a, b in zip(values[counts:], before[counts:])
            ):
                raise ValueError(f"{label} disagrees with the airline totals: {key}")


def describe_release(tables):
    airlines_by_period = {}
    for year, month, airline, *_ in tables["airline_delay"]:
        airlines_by_period.setdefault(f"{year:04d}-{month:02d}", set()).add(airline)
    periods = sorted(airlines_by_period)
    airlines = sorted(set().union(*airlines_by_period.values()))
    return periods, airlines, {period: sorted(airlines_by_period[period]) for period in periods}


def json_bytes(value, *, indent=None):
    return (json.dumps(value, ensure_ascii=False, allow_nan=False, indent=indent) + "\n").encode("utf-8")


def table_entry(name, rows, payload):
    return {
        "columns": list(SCHEMAS[name]),
        "rows": len(rows),
        "bytes": len(payload),
        "sha256": hashlib.sha256(payload).hexdigest(),
    }


def release_identity(periods, entries):
    digest = hashlib.sha256("".join(entries[name]["sha256"] for name in SCHEMAS).encode()).hexdigest()
    return f"{periods[0]}_{periods[-1]}-{digest[:12]}"


def scheduled_by_period(tables):
    scheduled_index = SCHEMAS["airline_delay"].index("scheduled_flights")
    totals = {}
    for row in tables["airline_delay"]:
        period = f"{row[0]:04d}-{row[1]:02d}"
        totals[period] = totals.get(period, 0) + row[scheduled_index]
    return totals


def verify_execution(execution, scheduled):
    if (
        not isinstance(execution, dict)
        or set(execution) != {
            "region", "instanceType", "sparkVersion", "deltaVersion", "pipelineSeconds", "scheduledFlights", "rawBytes",
        }
        or execution["scheduledFlights"] != sum(scheduled.values())
        or not all(type(execution[field]) is int and 0 < execution[field] < 2**53
                   for field in ("pipelineSeconds", "scheduledFlights", "rawBytes"))
        or not re.fullmatch(r"[a-z]{2}(-[a-z]+)+-[0-9]+", execution["region"])
        or not re.fullmatch(r"[a-z][a-z0-9-]+\.[a-z0-9]+", execution["instanceType"])
        or not all(re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", execution[field])
                   for field in ("sparkVersion", "deltaVersion"))
    ):
        raise ValueError("The AWS execution details do not match this release")


def aws_provenance(source, tables):
    verify_aws_release(source)
    run = json.loads((source / "run.json").read_bytes())
    scheduled = scheduled_by_period(tables)
    inputs = run["input_files"]
    if (
        run["environment"] != "aws-ec2" or run["periods"] != sorted(scheduled)
        or sorted(item["period"] for item in inputs) != sorted(scheduled)
        or {period: counts["scheduled_flights"] for period, counts in run["flight_counts_by_period"].items()} != scheduled
    ):
        raise ValueError("The AWS batch record disagrees with the published flight coverage or counts")
    execution = {
        "region": run["aws_region"],
        "instanceType": run["worker_instance_type"],
        "sparkVersion": run["runtime_versions"]["pyspark"],
        "deltaVersion": run["runtime_versions"]["delta-spark"],
        "pipelineSeconds": run["pipeline_seconds"],
        "scheduledFlights": sum(scheduled.values()),
        "rawBytes": sum(item["bytes"] for item in inputs),
    }
    verify_execution(execution, scheduled)
    produced = datetime.fromisoformat(run["finished_at"])
    if produced.utcoffset() is None:
        raise ValueError("The AWS completion time requires a time zone")
    return execution, produced.astimezone(timezone.utc)


def build_release(source, destination, origin):
    tables = {name: read_csv(source / f"{name}.csv", name) for name in SCHEMAS}
    validate_tables(tables)
    periods, airlines, airlines_by_period = describe_release(tables)
    if origin == "AWS EC2":
        execution, produced = aws_provenance(source, tables)
    else:
        execution = None
        source_timestamp = max((source / f"{name}.csv").stat().st_mtime for name in SCHEMAS)
        produced = datetime.fromtimestamp(source_timestamp, timezone.utc)

    destination.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".data-release-", dir=destination.parent) as directory:
        stage = Path(directory)
        entries = {}
        for name, rows in tables.items():
            payload = (json.dumps({"rows": rows}, ensure_ascii=False, allow_nan=False, separators=(",", ":")) + "\n").encode()
            (stage / f"{name}.json").write_bytes(payload)
            entries[name] = table_entry(name, rows, payload)
        manifest = {
            "version": 1,
            "releaseId": release_identity(periods, entries),
            "producedAt": produced.isoformat(timespec="seconds"),
            "origin": origin,
            "periods": periods,
            "airlines": airlines,
            "airlinesByPeriod": airlines_by_period,
            "tables": entries,
        }
        if execution is not None:
            manifest["execution"] = execution
        (stage / "manifest.json").write_bytes(json_bytes(manifest, indent=2))
        # The manifest is published last. A Vercel build packages the whole directory as a release.
        for filename in (*(f"{name}.json" for name in SCHEMAS), "manifest.json"):
            os.replace(stage / filename, destination / filename)
    return manifest


def check_release(destination):
    manifest = json.loads((destination / "manifest.json").read_bytes())
    if manifest["version"] != 1 or manifest["origin"] not in ORIGINS or set(manifest["tables"]) != set(SCHEMAS):
        raise ValueError("Unsupported data release manifest")
    tables = {}
    for name in SCHEMAS:
        payload = (destination / f"{name}.json").read_bytes()
        rows = json.loads(payload)["rows"]
        if manifest["tables"][name] != table_entry(name, rows, payload):
            raise ValueError(f"{name}.json does not match the release manifest")
        tables[name] = rows
    validate_tables(tables)
    coverage = describe_release(tables)
    if tuple(manifest[key] for key in ("periods", "airlines", "airlinesByPeriod")) != coverage:
        raise ValueError("Release manifest coverage disagrees with the published tables")
    if manifest["releaseId"] != release_identity(coverage[0], manifest["tables"]):
        raise ValueError("Release ID disagrees with the published table checksums")
    if manifest["origin"] == "AWS EC2":
        verify_execution(manifest.get("execution"), scheduled_by_period(tables))
    elif "execution" in manifest:
        raise ValueError("AWS execution details require an AWS release")
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=OUTPUT_DIR)
    parser.add_argument("--destination", type=Path, default=PUBLIC_DATA)
    parser.add_argument("--origin", choices=ORIGINS, default=ORIGINS[0])
    parser.add_argument("--check", action="store_true", help="Validate the current static release without rewriting it.")
    args = parser.parse_args()
    try:
        release = check_release(args.destination) if args.check else build_release(
            args.source, args.destination, args.origin,
        )
    except (OSError, ValueError, KeyError, TypeError, csv.Error) as error:
        parser.exit(1, f"Release validation failed: {error}\n")
    print(f"{release['releaseId']} | {len(release['periods'])} reporting months | {release['origin']}")


if __name__ == "__main__":
    main()
