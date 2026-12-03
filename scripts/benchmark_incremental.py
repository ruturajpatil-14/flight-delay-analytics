"""Compare a real monthly update with a fresh V2 build on the same inputs."""

import argparse
import json
from pathlib import Path
import subprocess
import sys
import tempfile

from deploy.aws.run_artifacts import select_sources
from src.contracts import RAW_DIR, ROOT
from src.ingestion.plan import parse_period
from src.manifest import write_json


def execute(*args):
    subprocess.run([sys.executable, *map(str, args)], cwd=ROOT, check=True)


def build(work, raw, name, periods):
    job = work / name
    (job / "output").mkdir(parents=True, exist_ok=True)
    result = job / "result.json"
    selection = [value for period in periods for value in ("--period", period)]
    execute(ROOT / "run_pipeline.py", "--incremental", "--raw-dir", raw, "--lakehouse-root", job / "delta",
            "--output-dir", job / "output", "--result-file", result, *selection)
    return json.loads(result.read_text(encoding="utf-8"))


def release(work, name):
    source = work / name / "output"
    assets = work / name / "assets"
    execute("-m", "scripts.release_dashboard", "--source", source, "--destination", assets, "--require-route-explorer")
    return json.loads((assets / "manifest.json").read_text(encoding="utf-8"))


def compare(baseline, arrival, raw, parent):
    for period in (baseline, arrival):
        parse_period(period)
    if baseline >= arrival:
        raise ValueError("Choose an arrival month after the baseline month.")
    select_sources(raw, (baseline, arrival))
    parent.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="incremental-benchmark-", dir=parent))
    initial = build(work, raw, "incremental", [baseline])
    incremental = build(work, raw, "incremental", [baseline, arrival])
    full = build(work, raw, "full", [baseline, arrival])
    incremental_release, fresh_release = (release(work, name) for name in ("incremental", "full"))
    if incremental_release["releaseId"] != fresh_release["releaseId"]:
        raise ValueError("The incremental and full-build analytical checksums differ.")
    if incremental["changed_periods"] != [arrival] or full["changed_periods"] != [baseline, arrival]:
        raise ValueError("The benchmark processed a different set of months than requested.")
    result = {"baseline_month": baseline, "arrival_month": arrival, "baseline_seconds": initial["elapsed_seconds"],
              "release_id": incremental_release["releaseId"], "output_checksums_match": True}
    for name, report in (("incremental", incremental), ("full", full)):
        result[name] = {key: report[key] for key in ("changed_periods", "records_processed", "elapsed_seconds")}
    result["runtime_reduction_percent"] = round((1 - incremental["elapsed_seconds"] / full["elapsed_seconds"]) * 100, 2)
    write_json(work / "comparison.json", result)
    print(f"Benchmark evidence: {work / 'comparison.json'}", flush=True)
    print(json.dumps(result, indent=2), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline_month")
    parser.add_argument("arrival_month")
    parser.add_argument("--raw-dir", type=Path, default=RAW_DIR)
    parser.add_argument("--work-dir", type=Path, default=ROOT / "data" / ".v2-refresh" / "benchmarks")
    options = parser.parse_args()
    compare(options.baseline_month, options.arrival_month, options.raw_dir.resolve(), options.work_dir.resolve())


if __name__ == "__main__":
    main()
