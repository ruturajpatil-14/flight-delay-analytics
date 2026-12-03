"""Orchestrate local Bronze, Silver, Gold and dashboard publication."""

import argparse
import csv
import fcntl
import json
import os
from pathlib import Path
from uuid import uuid4

from py4j.protocol import Py4JJavaError
from pyspark.errors import PySparkException

from src.contracts import OUTPUT_DIR, RAW_DIR
from src.session import start_spark

STAGES = ("bronze", "silver", "gold", "export")


def run(analyses, raw_dir=RAW_DIR, output_dir=OUTPUT_DIR, *, through="export", silver_only=False):
    data_dir = raw_dir.parent
    bronze_dir = data_dir / "bronze"
    silver_dir = data_dir / "silver"
    gold_dir = data_dir / "gold"
    data_dir.mkdir(parents=True, exist_ok=True)
    run_id = uuid4().hex
    with (data_dir / ".medallion.lock").open("a+b") as lock:
        # Serialize writers across the separate Delta tables. The dashboard only needs
        # its CSV publication lock and can keep serving the previous validated outputs.
        fcntl.flock(lock, fcntl.LOCK_EX)
        if silver_only and not (silver_dir / "flights" / "_delta_log").is_dir():
            raise ValueError("Silver flights are missing. Run python3 run_pipeline.py --through silver first.")
        print(f"Pipeline run {run_id}", flush=True)
        spark = start_spark()
        try:
            if silver_only:
                print("Reading Silver Delta", flush=True)
                silver = spark.read.format("delta").load(str(silver_dir / "flights"))
            else:
                from src.ingestion.build_bronze import build_bronze

                print("Bronze | Validating and ingesting BTS sources", flush=True)
                bronze = build_bronze(spark, raw_dir, bronze_dir, run_id)
                if through == "bronze":
                    print("Bronze complete", flush=True)
                    return
                from src.cleaning.build_silver import build_silver

                print("Silver | Typing flight records and checking data quality", flush=True)
                silver = build_silver(spark, bronze, silver_dir, run_id)
                if through == "silver":
                    print("Silver complete", flush=True)
                    return
            from src.analytics.gold import build_gold

            print(f"Gold | Building and validating {len(analyses)} Delta tables", flush=True)
            gold_tables = build_gold(spark, silver, gold_dir, analyses)
            if through == "gold":
                print("Gold complete", flush=True)
                return
            from src.export.export_gold import export_gold

            print("Export | Publishing validated Gold CSVs", flush=True)
            export_gold(gold_tables, output_dir)
            print(f"Pipeline complete | {len(gold_tables)} dashboard CSVs in {output_dir}", flush=True)
        finally:
            spark.stop()


def run_cli(analyses, *, silver_only=False):
    parser = argparse.ArgumentParser(
        description="Build an analytical table from Silver Delta." if silver_only
        else "Run the local Bronze → Silver → Gold → CSV pipeline."
    )
    if not silver_only:
        parser.add_argument("--raw-dir", type=Path, default=RAW_DIR, help="Source folder alongside the Delta layer directories.")
        parser.add_argument("--through", choices=STAGES, default="export", help="Stop after this phase in V1.")
        parser.add_argument("--incremental", action="store_true", help="Build or refresh the separate V2 lakehouse.")
        parser.add_argument("--migrate-v1", action="store_true", help="Copy a validated V1 snapshot into a fresh V2 lakehouse.")
        parser.add_argument("--v1-root", type=Path, help="V1 Delta directories, defaulting to the raw directory's parent.")
        parser.add_argument("--lakehouse-root", help="V2 local path or s3://bucket/prefix.")
        parser.add_argument("--output-dir", type=Path, help="Output directory for the five dashboard CSVs.")
        parser.add_argument("--route-output-dir", type=Path, help="V2 output directory for Route Explorer CSVs.")
        parser.add_argument("--source-urls-json", "--source-urls", type=Path, help="JSON map with source filenames or periods as keys and BTS URLs as values.")
        parser.add_argument("--period", action="append", default=[], help="Select a YYYY-MM reporting month. Repeat as needed.")
        parser.add_argument("--dry-run", "--plan", action="store_true", help="Report V2 changes without modifying data.")
        parser.add_argument("--result-file", type=Path, help="Write the V2 plan or successful release report as JSON.")
    args = parser.parse_args()
    try:
        if not silver_only and (args.incremental or args.migrate_v1 or args.dry_run):
            from src.incremental import run_incremental
            from src.storage import DEFAULT_LAKEHOUSE, Lakehouse

            if args.through != "export" or (args.dry_run and args.migrate_v1):
                raise ValueError("V2 migration and updates validate every stage before export. Use --plan to preview ordinary updates.")
            urls = json.loads(args.source_urls_json.read_text()) if args.source_urls_json else {}
            if not isinstance(urls, dict) or any(not isinstance(url, str) for url in urls.values()):
                raise ValueError("Provide a JSON object mapping a source filename or period to its URL.")
            lakehouse = Lakehouse(args.lakehouse_root or os.getenv("FLIGHT_LAKEHOUSE_ROOT") or DEFAULT_LAKEHOUSE)
            output_dir = args.output_dir or OUTPUT_DIR / "v2"
            run_incremental(
                analyses, lakehouse, args.raw_dir, output_dir, args.route_output_dir or output_dir / "route_explorer",
                result_file=args.result_file, selected=args.period, urls=urls, plan=args.dry_run,
                migrate_from=(args.v1_root or args.raw_dir.parent) if args.migrate_v1 else None,
            )
        else:
            run(
                analyses, raw_dir=getattr(args, "raw_dir", RAW_DIR), output_dir=getattr(args, "output_dir", None) or OUTPUT_DIR,
                through=getattr(args, "through", "export"), silver_only=silver_only,
            )
    except Py4JJavaError as error:
        detail = error.java_exception.getMessage() or str(error)
        raise SystemExit(f"Pipeline failed: {detail.splitlines()[0]}") from None
    except (OSError, ValueError, csv.Error, PySparkException) as error:
        raise SystemExit(f"Pipeline failed: {error}") from None
