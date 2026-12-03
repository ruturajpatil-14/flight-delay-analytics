"""The V2 month-based pipeline and its publication boundary."""

import fcntl
import json
import os
import shutil
import tempfile
from contextlib import ExitStack, contextmanager
from pathlib import Path
from time import monotonic
from uuid import uuid4

from src.analytics.gold import GOLD_SCHEMAS, analytical_flights, build_gold, validate_gold
from src.analytics.route_explorer import build_route_explorer, export_route_explorer, validate_route_explorer
from src.cleaning.build_silver import materialize_silver
from src.export.export_gold import export_gold
from src.ingestion.build_bronze import append_audit, read_bronze_sources, verify_snapshot
from src.ingestion.plan import parse_period, period_label, plan_sources, source_url
from src.manifest import read_local_state, read_state, record, utc_now, write_json
from src.route_contracts import ROUTE_EXPLORER_TABLES, ROUTE_SCHEMAS
from src.session import start_spark
from src.storage import REPORTING_PARTITIONS, SOURCE_PARTITIONS, month_predicate, replace_months, table_version, versioned_delta

BRONZE = "bronze/flights"
SILVER = "silver/flights"
QUARANTINE = "silver/quarantine"
QUALITY = "silver/quality_report"
BASE_TABLES = (BRONZE, SILVER, QUARANTINE, QUALITY)
TABLES = (*BASE_TABLES, *(f"gold/{name}" for name in (*GOLD_SCHEMAS, *ROUTE_EXPLORER_TABLES)))
OUTPUT_MARKER = ".lakehouse-release.json"


@contextmanager
def writer_lock(lakehouse):
    if lakehouse.is_s3:
        # AWS batch admission holds the persistent lakehouse lease before Spark starts.
        yield
        return
    lakehouse.root.mkdir(parents=True, exist_ok=True)
    with (lakehouse.root / ".writer.lock").open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def persisted_versions(spark, lakehouse):
    return {name: table_version(spark, lakehouse.table(name)) for name in TABLES}


def _route_tables(spark, lakehouse, silver, periods, routes):
    extension = build_route_explorer(silver)
    tables = {
        name: replace_months(
            spark, frame, lakehouse.table(f"gold/{name}"), periods, REPORTING_PARTITIONS, max_files=2,
        )
        for name, frame in extension.items()
    }
    validate_route_explorer(silver, tables, routes)
    return tables


def process_changes(spark, lakehouse, changes, analyses, run_id, urls):
    periods = [(source.year, source.month) for source in changes]
    bronze = replace_months(
        spark, read_bronze_sources(spark, changes, run_id), lakehouse.table(BRONZE),
        periods, SOURCE_PARTITIONS, max_files=8, merge_schema=True,
    )
    verify_snapshot(bronze, changes)
    version = table_version(spark, lakehouse.table(BRONZE))
    append_audit(
        spark, lakehouse.table("bronze"), [(source.identity(), source.notes) for source in changes],
        run_id, version, "INGESTED",
    )

    def write_silver(name, frame, max_files):
        return replace_months(
            spark, frame, lakehouse.table(f"silver/{name}"),
            periods, SOURCE_PARTITIONS, max_files=max_files, merge_schema=True,
        )

    silver = materialize_silver(bronze, run_id, write_silver)

    def write_gold(name, frame):
        return replace_months(
            spark, frame, lakehouse.table(f"gold/{name}"), periods, REPORTING_PARTITIONS, max_files=1,
        )

    gold = build_gold(spark, silver, None, analyses, write=write_gold)
    _route_tables(spark, lakehouse, silver, periods, gold["route_hotspots"])
    quality = {
        (row["source_year"], row["source_month"]): row
        for row in versioned_delta(spark, lakehouse.table(QUALITY))
        .where(month_predicate(periods, SOURCE_PARTITIONS)).collect()
    }
    timestamp = utc_now()
    return [
        {
            "year": source.year, "month": source.month, "source_file": source.path.name,
            "source_url": source_url(urls, source.path.name, source.year, source.month),
            "sha256": source.checksum, "bytes": source.fingerprint[2],
            "bronze_rows": source.row_count, "silver_rows": quality[(source.year, source.month)]["silver_rows"],
            "quarantined_rows": quality[(source.year, source.month)]["quarantined_rows"],
            "ingested_at": timestamp, "last_successful_processed_at": timestamp, "status": "SUCCEEDED",
        }
        for source in changes
    ]


def _serving_outputs(report, output_dir, route_dir):
    marker = output_dir / OUTPUT_MARKER
    try:
        current = json.loads(marker.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    return (
        current == {"run_id": report["run_id"], "route_dir": str(route_dir)}
        and all((output_dir / f"{name}.csv").is_file() for name in GOLD_SCHEMAS)
        and all((route_dir / f"{name}.csv").is_file() for name in ROUTE_EXPLORER_TABLES)
    )


def _publish_exports(gold, routes, output_dir, route_dir, report):
    """Validate and stage both export sets before replacing live local files."""
    output_dir.mkdir(parents=True, exist_ok=True)
    route_dir.mkdir(parents=True, exist_ok=True)
    with ExitStack() as stack:
        # Each stage is on its output filesystem, including a custom route path.
        gold_stage = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix=".flight-gold-", dir=output_dir)))
        route_stage = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix=".flight-route-", dir=route_dir)))
        export_gold(gold, gold_stage / "csv")
        export_route_explorer(routes, route_stage)
        files = {
            **{output_dir / f"{name}.csv": gold_stage / "csv" / f"{name}.csv" for name in gold},
            **{route_dir / f"{name}.csv": route_stage / f"{name}.csv" for name in routes},
        }
        lock = stack.enter_context((output_dir.parent / ".flight-analytics.lock").open("a+b"))
        fcntl.flock(lock, fcntl.LOCK_EX)
        backups = {}
        replaced = []
        try:
            for target, staging in files.items():
                if target.exists():
                    backup = staging.parent / f".previous-{target.name}"
                    shutil.copyfile(target, backup)
                    backups[target] = backup
            for target, staging in files.items():
                staging.replace(target)
                replaced.append(target)
            write_json(output_dir / OUTPUT_MARKER, {"run_id": report["run_id"], "route_dir": str(route_dir)})
        except OSError:
            for target in replaced:
                if target in backups:
                    backups[target].replace(target)
                else:
                    target.unlink()
            raise


def export_release(spark, lakehouse, report, output_dir, route_dir):
    versions = report["table_versions"]
    gold = {
        name: versioned_delta(spark, lakehouse.table(f"gold/{name}"), versions[f"gold/{name}"]).select(*schema)
        for name, schema in GOLD_SCHEMAS.items()
    }
    routes = {
        name: versioned_delta(spark, lakehouse.table(f"gold/{name}"), versions[f"gold/{name}"]).select(*schema)
        for name, schema in ROUTE_SCHEMAS.items()
    }
    _publish_exports(gold, routes, output_dir, route_dir, report)


def _build_report(spark, lakehouse, state, run_id, processed, elapsed, mode):
    versions = persisted_versions(spark, lakehouse)
    previous = {
        period_label(source["year"], source["month"]): source
        for source in (state["current"] or {}).get("processed_sources", [])
    }
    changed = {}
    for source in processed:
        label = period_label(source["year"], source["month"])
        changed[label] = {
            **source, "bronze_version": versions[BRONZE], "silver_version": versions[SILVER],
            "gold_version": versions["gold/airline_delay"],
        }
    return {
        "status": "SUCCEEDED", "mode": mode, "run_id": run_id, "changed_periods": sorted(changed),
        "processed_sources": [source for _, source in sorted({**previous, **changed}.items())],
        "records_processed": sum(source["bronze_rows"] for source in processed),
        "elapsed_seconds": round(elapsed, 3), "table_versions": versions,
    }


def _plan_result(state, rows, start):
    return {
        "status": "PLANNED", "changed_periods": [
            period_label(row["year"], row["month"]) for row in rows if row["change"] != "UNCHANGED"
        ],
        "pending_periods": state["pending_periods"],
        "processed_sources": (state["current"] or {}).get("processed_sources", []),
        "requested_sources": rows, "elapsed_seconds": round(monotonic() - start, 3),
    }


def _print_result(report, result_file):
    if result_file is not None:
        write_json(result_file, report)
    print(json.dumps({key: value for key, value in report.items() if key not in ("processed_sources", "requested_sources")}),
          flush=True)
    return report


def run_incremental(analyses, lakehouse, raw_dir, output_dir, route_dir, *, result_file=None, selected=(),
                    urls=None, plan=False, migrate_from=None):
    if set(analyses) != set(GOLD_SCHEMAS):
        raise ValueError("Incremental release requires the five V1 analyses.")
    urls = urls or {}
    selected = set(selected)
    for label in selected:
        parse_period(label)
    output_dir, route_dir = output_dir.resolve(), route_dir.resolve()
    started = monotonic()
    with writer_lock(lakehouse):
        if plan and (state := read_local_state(lakehouse)) is not None:
            _, rows = plan_sources(raw_dir, state, selected)
            return _print_result(_plan_result(state, rows, started), result_file)

        spark = start_spark(s3=lakehouse.is_s3)
        try:
            state = read_state(spark, lakehouse)
            if migrate_from is not None:
                from src.migration import prepare_migration

                migration = prepare_migration(spark, lakehouse, migrate_from, raw_dir, selected, state)
                changed = sorted(migration.periods)
            else:
                changes, rows = plan_sources(raw_dir, state, selected)
                if plan:
                    return _print_result(_plan_result(state, rows, started), result_file)
                changed = sorted(period_label(source.year, source.month) for source in changes)
                for source in changes:
                    source_url(urls, source.path.name, source.year, source.month)

            if not changed:
                previous = state["current"]
                if not _serving_outputs(previous, output_dir, route_dir):
                    export_release(spark, lakehouse, previous, output_dir, route_dir)
                return _print_result(
                    {**previous, "status": "UNCHANGED", "changed_periods": [], "records_processed": 0,
                     "elapsed_seconds": round(monotonic() - started, 3)},
                    result_file,
                )

            run_id = uuid4().hex
            print(f"Processing reporting months {', '.join(changed)}.", flush=True)
            state = record(spark, lakehouse, state, run_id, "STARTED", pending=changed)
            try:
                if migrate_from is not None:
                    processed = migration.copy(spark, lakehouse, run_id, urls)
                else:
                    processed = process_changes(spark, lakehouse, changes, analyses, run_id, urls)
                report = _build_report(
                    spark, lakehouse, state, run_id, processed, monotonic() - started,
                    "migration" if migrate_from is not None else "incremental",
                )
                # Delta and staged dashboards are both verified before the release is advanced.
                export_release(spark, lakehouse, report, output_dir, route_dir)
                report["elapsed_seconds"] = round(monotonic() - started, 3)
                state = record(spark, lakehouse, state, run_id, "SUCCEEDED", current=report, pending=[])
            except Exception as error:
                try:
                    record(spark, lakehouse, state, run_id, "FAILED", detail=str(error).splitlines()[0])
                except Exception as audit_error:
                    error.add_note(f"Failed to append the failure event. {audit_error}")
                raise
            return _print_result(report, result_file)
        finally:
            spark.stop()
