"""Build the initial partitioned V2 baseline from independently versioned V1 data."""

import fcntl
import json
from dataclasses import dataclass
from pathlib import Path

from delta.tables import DeltaTable

from src.analytics.gold import GOLD_SCHEMAS, analytical_flights, validate_gold
from src.incremental import BRONZE, QUALITY, QUARANTINE, SILVER, _route_tables
from src.ingestion.build_bronze import append_audit
from src.ingestion.plan import checksum, parse_period, period_label, source_url
from src.manifest import utc_now
from src.storage import REPORTING_PARTITIONS, SOURCE_PARTITIONS, month_predicate, replace_months, table_version, versioned_delta

V1_TABLES = (BRONZE, SILVER, QUARANTINE, QUALITY, *(f"gold/{name}" for name in GOLD_SCHEMAS))


@dataclass(frozen=True)
class Migration:
    periods: tuple[str, ...]
    tables: dict
    sources: tuple[dict, ...]

    def copy(self, spark, lakehouse, run_id, urls):
        months = [parse_period(label) for label in self.periods]
        written = {}
        for name, frame in self.tables.items():
            partitions = REPORTING_PARTITIONS if name.startswith("gold/") else SOURCE_PARTITIONS
            written[name] = replace_months(
                spark, frame, lakehouse.table(name), months, partitions,
                max_files=8 if name in (BRONZE, SILVER) else 2,
            )
            if name.startswith("gold/") and (
                frame.exceptAll(written[name]).take(1) or written[name].exceptAll(frame).take(1)
            ):
                raise ValueError(f"V2 migration differs from the pinned V1 {name} records.")

        gold = {name: written[f"gold/{name}"] for name in GOLD_SCHEMAS}
        validate_gold(analytical_flights(written[SILVER]), gold)
        _route_tables(spark, lakehouse, written[SILVER], months, gold["route_hotspots"])
        counts = {
            name: {
                (row["source_year"], row["source_month"]): row["count"]
                for row in written[name].groupBy(*SOURCE_PARTITIONS).count().collect()
            }
            for name in (BRONZE, SILVER, QUARANTINE)
        }
        quality = {
            (row["source_year"], row["source_month"]): row
            for row in written[QUALITY].collect()
        }
        audit, processed = [], []
        timestamp = utc_now()
        for source in self.sources:
            year, month, name = (source[key] for key in ("source_year", "source_month", "source_file"))
            key = year, month
            report = quality[key]
            values = (
                counts[BRONZE][key] == source["row_count"] == report["bronze_rows"],
                counts[SILVER][key] == report["silver_rows"],
                counts[QUARANTINE].get(key, 0) == report["quarantined_rows"],
                report["bronze_rows"] == report["silver_rows"] + report["quarantined_rows"],
                source["source_checksum"] == report["source_checksum"],
            )
            if not all(values):
                raise ValueError(f"V2 migration does not reconcile Bronze, Silver and quarantine for {period_label(*key)}.")
            processed.append({
                "year": year, "month": month, "source_file": name, "source_url": source_url(urls, name, year, month),
                "sha256": source["source_checksum"], "bytes": source["bytes"], "bronze_rows": report["bronze_rows"],
                "silver_rows": report["silver_rows"], "quarantined_rows": report["quarantined_rows"],
                "ingested_at": timestamp, "last_successful_processed_at": timestamp, "status": "SUCCEEDED",
            })
            audit.append(({key: value for key, value in source.items() if key != "bytes"}, "Copied from a pinned V1 Delta snapshot."))

        append_audit(
            spark, lakehouse.table("bronze"), audit, run_id, table_version(spark, lakehouse.table(BRONZE)), "MIGRATED",
        )
        return processed


def prepare_migration(spark, lakehouse, v1_root, raw_dir, selected, state):
    if state["current"]:
        raise ValueError("V1 migration requires a V2 destination without a successful release.")
    v1_root = Path(v1_root).resolve()
    if not lakehouse.is_s3 and (
        v1_root == lakehouse.root or any(
            (v1_root / name).is_relative_to(lakehouse.root)
            or lakehouse.root.is_relative_to(v1_root / name)
            for name in V1_TABLES
        )
    ):
        raise ValueError("Choose an independent V2 destination to preserve the V1 tables.")
    if not all(DeltaTable.isDeltaTable(spark, str(v1_root / name)) for name in V1_TABLES):
        raise ValueError(f"V1 Delta tables are missing under {v1_root}.")

    # Capture one V1 version set under its familiar writer lock, then time travel
    # independently to those versions while the destination is being written.
    with (v1_root / ".medallion.lock").open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_SH)
        versions = {name: table_version(spark, v1_root / name) for name in V1_TABLES}
        bronze_history = DeltaTable.forPath(spark, str(v1_root / BRONZE)).history(1).first()
        manifest = json.loads(bronze_history["userMetadata"] or "{}")
    if manifest.get("bronze_schema") != 1 or not manifest.get("files"):
        raise ValueError("The V1 Bronze commit lacks its checksum manifest.")
    sources = {}
    for file in manifest["files"]:
        label = period_label(file["source_year"], file["source_month"])
        if selected and label not in selected:
            continue
        local = raw_dir / file["source_file"]
        if not local.is_file() or checksum(local) != file["source_checksum"]:
            raise ValueError(f"V1 checksum does not match the current raw source for {label}.")
        sources[label] = {**file, "bytes": local.stat().st_size}
    if missing := (selected | set(state["pending_periods"])).difference(sources):
        raise ValueError(f"V1 migration lacks selected or interrupted months {', '.join(sorted(missing))}.")
    periods = tuple(sorted(sources))
    months = [parse_period(label) for label in periods]
    tables = {}
    for name, version in versions.items():
        partitions = REPORTING_PARTITIONS if name.startswith("gold/") else SOURCE_PARTITIONS
        tables[name] = versioned_delta(spark, v1_root / name, version).where(month_predicate(months, partitions))
    return Migration(periods, tables, tuple(sources[period] for period in periods))
