"""Orchestrate local Bronze, Silver, Gold and dashboard publication."""

import argparse
import csv
import fcntl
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
        parser.add_argument("--through", choices=STAGES, default="export", help="Stop after this phase.")
    args = parser.parse_args()
    try:
        run(analyses, raw_dir=getattr(args, "raw_dir", RAW_DIR), through=getattr(args, "through", "export"), silver_only=silver_only)
    except Py4JJavaError as error:
        detail = error.java_exception.getMessage() or str(error)
        raise SystemExit(f"Pipeline failed: {detail.splitlines()[0]}") from None
    except (OSError, ValueError, csv.Error, PySparkException) as error:
        raise SystemExit(f"Pipeline failed: {error}") from None
