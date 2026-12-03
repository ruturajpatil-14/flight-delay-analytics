"""Local Airflow task entry points. Each run records its state on disk."""

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

from orchestration import publish
from orchestration.sources import read_json, stage_sources, write_json
from src.contracts import ROOT

SKIP = 99


class Refresh:
    def __init__(self, root, run_id, mode=None):
        self.root = Path(root).resolve()
        self.home = self.root / "data" / ".v2-refresh"
        self.run_id = run_id
        self.work = self.home / "runs" / hashlib.sha256(run_id.encode()).hexdigest()[:20]
        self.configuration = read_json(self.work / "configuration.json") or {
            "mode": mode or os.getenv("FLIGHT_EXECUTION_MODE", "dry-run"),
            "region": os.getenv("FLIGHT_AWS_REGION", "ap-south-1"),
            "stack": os.getenv("FLIGHT_LAKEHOUSE_STACK", "flight-analytics-v2-lakehouse"),
            "retry": os.getenv("FLIGHT_DAG_RETRY_SUFFIX") or os.getenv("FLIGHT_AWS_RETRY_SUFFIX", ""),
            "scheduled_period": os.getenv("FLIGHT_AWS_SCHEDULED_PERIOD", ""),
        }
        self.mode = self.configuration["mode"]
        if self.mode not in {"dry-run", "local", "aws"}:
            raise ValueError("FLIGHT_EXECUTION_MODE must be dry-run, local, or aws")
        if not re.fullmatch(r"[a-z0-9]{0,7}", self.configuration.get("retry", "")):
            raise ValueError("Choose a retry suffix of up to seven lowercase letters or digits")
        if not re.fullmatch(r"(?:2026-(?:0[1-9]|1[0-2]))?", self.configuration.get("scheduled_period", "")):
            raise ValueError("A preapproved scheduled month must use 2026-MM")

    def command(self, *args, capture=False):
        env = {**os.environ, "FLIGHT_RAW_DIR": str(self.work / "inputs"),
               "FLIGHT_SOURCE_URLS_FILE": str(self.work / "source-urls.json")}
        return subprocess.run([str(arg) for arg in args], cwd=self.root, env=env, text=True, check=True,
                              stdout=subprocess.PIPE if capture else None).stdout

    def batch(self, run_id, *args, capture=False):
        region = self.configuration["region"]
        stack = self.configuration["stack"]
        return self.command("bash", "deploy/aws/batch.sh", region, stack, run_id, *args, capture=capture)

    def pipeline(self, result, *args):
        self.command(sys.executable, "run_pipeline.py", "--incremental", "--raw-dir", self.work / "inputs",
                     "--lakehouse-root", self.root / "data" / "lakehouse", "--output-dir", self.work / "exports",
                     "--source-urls-json", self.work / "source-urls.json", "--result-file", result, *args)

    def sources(self):
        existing = read_json(self.work / "sources.json")
        if existing:
            return existing
        upper_month = os.getenv("FLIGHT_DAG_THROUGH_MONTH") or os.getenv("FLIGHT_THROUGH_MONTH", "12")
        return stage_sources(self.root, self.work, through_month=int(upper_month), dry_run=self.mode == "dry-run",
                             check_bts=os.getenv("FLIGHT_CHECK_BTS", "1") == "1")

    def detect(self):
        if self.mode == "dry-run":
            result = {"reason": "Dry run", **read_json(self.work / "sources.json")}
            if result["checksums"]:
                candidate = self.work / "local-plan.json"
                self.pipeline(candidate, "--dry-run")
                result["local_plan"] = read_json(candidate)
            return result, True

        if self.mode == "local":
            candidate = self.work / "local-plan.json"
            self.pipeline(candidate, "--dry-run")
            result = read_json(candidate)
            return result, not result["changed_periods"]

        result = json.loads(self.batch("planning", "plan", capture=True))
        latest = result.get("latest_run_id")
        if result["changed_periods"]:
            suffix = self.configuration.get("retry")
            period = self.configuration.get("scheduled_period")
            if period and result["changed_periods"] == [period] and not suffix:
                result["worker_run_id"] = f"refresh-{period}"
            else:
                result["worker_run_id"] = "refresh-" + result["candidate_hash"][:24] + (f"-{suffix}" if suffix else "")
            return result, False

        # A finished AWS run may still need to be packaged or promoted after a failure.
        memo = "published.json" if os.getenv("FLIGHT_VERCEL_APPROVED") == "1" else "prepared.json"
        seen = read_json(self.home / memo).get("aws_run_id")
        result["recover_run_id"] = latest if latest and latest != seen else None
        return result, result["recover_run_id"] is None

    def process(self):
        plan = read_json(self.work / "detect_changes.json")["details"]
        if self.mode == "local":
            result = self.work / "local-result.json"
            self.pipeline(result)
            summary = read_json(result)
            if summary.get("status") not in {"SUCCEEDED", "UNCHANGED"}:
                raise ValueError("Local incremental processing did not finish successfully")
            return {"origin": "Local Spark", "exports": str(self.work / "exports"),
                    "changed_periods": summary.get("changed_periods", []),
                    "records_processed": summary.get("records_processed")}

        worker_run = plan.get("worker_run_id")
        cloud_run = worker_run or plan["recover_run_id"]
        exports = self.work / "aws-release"
        completed = read_json(exports / "run.json")
        if completed.get("status") != "succeeded":
            if worker_run:
                approved = os.getenv("FLIGHT_AWS_APPROVED_RUN_IDS", "").split(",")
                if os.getenv("FLIGHT_AWS_APPROVED") != "1" or worker_run not in approved:
                    raise ValueError(f"AWS approval is required for planned run {worker_run}")
                write_json(self.work / "worker.json", {"id": worker_run})
                self.batch(worker_run, "stage")
                self.batch(worker_run, "start")
                self.batch(worker_run, "wait")
            self.batch(cloud_run, "fetch", exports)
        return {"origin": "AWS EC2", "exports": str(exports), "aws_run_id": cloud_run}

    def verify(self):
        processed = read_json(self.work / "process.json")["details"]
        assets = self.work / "dashboard-data"
        self.command(sys.executable, "-m", "scripts.release_dashboard", "--source", processed["exports"],
                     "--destination", assets, "--origin", processed["origin"], "--require-route-explorer")
        self.command(sys.executable, "-m", "scripts.release_dashboard", "--destination", assets,
                     "--check", "--require-route-explorer")
        details = {"assets": str(assets), "release_id": read_json(assets / "manifest.json")["releaseId"],
                   **processed}
        if self.mode == "aws":
            write_json(self.home / "prepared.json", details)
        return details

    def deploy(self):
        details = read_json(self.work / "verify_release.json")["details"]
        if self.mode != "aws" or os.getenv("FLIGHT_VERCEL_APPROVED") != "1":
            return {"status": "prepared", "release_id": details["release_id"], "assets": details["assets"]}
        result = publish.deploy(self.root, Path(details["assets"]), os.getenv("FLIGHT_VERCEL_URL", ""))
        write_json(self.home / "published.json", {**result, "aws_run_id": details["aws_run_id"]})
        return result

    def cleanup(self):
        worker = read_json(self.work / "worker.json")
        if worker:
            self.batch(worker["id"], "cleanup")
        snapshot = self.work / "inputs"
        if snapshot.is_dir():
            shutil.rmtree(snapshot)
        return {"temporary_worker": worker.get("id")}

    def finish(self):
        steps = {step: read_json(self.work / f"{step}.json") for step in TASKS}
        failed = [step for step, outcome in steps.items() if outcome.get("state") in {"failed", "running"}]
        skipped = steps["detect_changes"].get("state") == "skipped"
        if skipped and steps["cleanup"].get("state") != "succeeded" and "cleanup" not in failed:
            failed.append("cleanup")
        if not failed and not skipped:
            failed = [step for step, outcome in steps.items() if outcome.get("state") != "succeeded"]
        summary = {"run_id": self.run_id, "mode": self.mode, "steps": steps,
                   "status": "failed" if failed else "skipped" if skipped else "succeeded"}
        write_json(self.work / "summary.json", summary)
        if failed:
            raise ValueError("Refresh did not complete: " + ", ".join(failed))
        return summary


TASKS = {
    "discover_sources": Refresh.sources,
    "detect_changes": Refresh.detect,
    "process": Refresh.process,
    "verify_release": Refresh.verify,
    "deploy_dashboard": Refresh.deploy,
    "cleanup": Refresh.cleanup,
}


def execute(refresh, step):
    if not (refresh.work / "configuration.json").is_file():
        write_json(refresh.work / "configuration.json", refresh.configuration)
    if step == "record_execution":
        outcome = refresh.finish()
        print(f"Refresh status: {outcome['status']}. Details: {refresh.work / 'summary.json'}")
        return 0
    path = refresh.work / f"{step}.json"
    write_json(path, {"state": "running", "started_at": datetime.now(timezone.utc).isoformat()})
    try:
        details = TASKS[step](refresh)
        if step == "detect_changes":
            details, skipped = details
        else:
            skipped = False
        state = "skipped" if skipped else "succeeded"
        write_json(path, {"state": state, "details": details})
        print(f"{step}: {state}", flush=True)
        if step == "detect_changes":
            print(json.dumps(details, indent=2), flush=True)
        return SKIP if skipped else 0
    except Exception as error:
        write_json(path, {"state": "failed", "error": str(error)})
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("step", choices=(*TASKS, "record_execution"))
    parser.add_argument("--dag-run", required=True)
    args = parser.parse_args()
    return execute(Refresh(ROOT, args.dag_run), args.step)


if __name__ == "__main__":
    raise SystemExit(main())
