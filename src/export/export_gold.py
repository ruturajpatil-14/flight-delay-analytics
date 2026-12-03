"""Export validated Gold Delta tables to stable, dashboard-compatible CSVs."""

import csv
import fcntl
import os
import shutil
import tempfile
from pathlib import Path

from pyspark.sql import DataFrame

from src.contracts import SCHEMAS


def _write_csv(frame: DataFrame, staging: Path, name: str):
    # Gold may contain additional measures. Serve the existing CSV schema in exact column order.
    columns = SCHEMAS[name]
    spark_dir = staging / name
    (
        frame.select(*columns).coalesce(1).write
        .option("header", True).option("escape", '"').csv(str(spark_dir))
    )
    parts = list(spark_dir.glob("part-*.csv"))
    if len(parts) != 1:
        raise ValueError(f"Expected one Spark CSV part for {name}; found {len(parts)}.")
    part = parts[0]
    with part.open(encoding="utf-8", newline="") as stream:
        if next(csv.reader(stream, strict=True), []) != list(columns):
            raise ValueError(f"The staged header for {name}.csv does not match its dashboard schema.")
    part.replace(staging / f"{name}.csv")
    shutil.rmtree(spark_dir)


def _publish(staging, output_dir, names):
    # Lock only during the swap, so the dashboard can keep reading the prior publication.
    with (output_dir.parent / ".flight-analytics.lock").open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        previous = staging / "previous"
        previous.mkdir()
        for name in names:
            target = output_dir / f"{name}.csv"
            if target.exists():
                os.link(target, previous / target.name)

        replaced = []
        try:
            for name in names:
                target = output_dir / f"{name}.csv"
                (staging / target.name).replace(target)
                replaced.append(target)
        except OSError:
            for target in replaced:
                backup = previous / target.name
                if backup.exists():
                    backup.replace(target)
                else:
                    target.unlink()
            raise


def export_gold(tables: dict[str, DataFrame], output_dir: Path):
    if not tables or set(tables).difference(SCHEMAS):
        raise ValueError("Select one or more known Gold tables for export.")
    output_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".flight-stage-", dir=output_dir) as directory:
        staging = Path(directory)
        for name, table in tables.items():
            _write_csv(table, staging, name)
        _publish(staging, output_dir, tables)
    for name in tables:
        print(f"Saved {output_dir / name}.csv")
