"""Manage a guarded, single-writer EC2 batch without moving lakehouse storage."""

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from deploy.aws.run_artifacts import (
    ROOT, SOURCE_PATTERN, V2_OUTPUT_PATHS, archive_code, gzip_source, month_keys, read_json, select_sources,
    sha256, utc_now, verify_release, write_json,
)

HERE = Path(__file__).resolve().parent
WORKER_TYPE = "m7i-flex.large"
AMI_PARAMETER = "/aws/service/canonical/ubuntu/server/noble/stable/current/amd64/hvm/ebs-gp3/ami-id"
LATEST_KEY = "manifests/latest-batch.json"
PENDING_KEY = "manifests/pending-months.json"
LOCK_KEY = "manifests/batch-writer.lock"
RUN_PATTERN = re.compile(r"^[a-z0-9][a-z0-9-]{0,39}$")
STACK_PATTERN = re.compile(r"^[A-Za-z][A-Za-z0-9-]{0,127}$")
REGION_PATTERN = re.compile(r"^[a-z]{2}(-[a-z]+)+-[0-9]+$")
MAX_RUNTIME = 90


class AwsError(RuntimeError):
    """AWS CLI error details without emitting command arguments or credentials."""


class Aws:
    def __init__(self, region):
        self.region = region
        if not shutil.which("aws"):
            raise ValueError("AWS CLI v2 is required. Configure it for the intended AWS account.")

    def run(self, *args, region=None):
        completed = subprocess.run(
            ["aws", "--no-cli-pager", "--region", region or self.region, *map(str, args)],
            capture_output=True, text=True, check=False,
        )
        if completed.returncode:
            raise AwsError(completed.stderr.strip() or f"AWS CLI exited with {completed.returncode}.")
        return completed.stdout

    def json(self, *args, region=None):
        return json.loads(self.run(*args, "--output", "json", region=region))

    def stack(self, name):
        try:
            return self.json("cloudformation", "describe-stacks", "--stack-name", name)["Stacks"][0]
        except AwsError as error:
            if "ValidationError" in str(error) and "does not exist" in str(error):
                return None
            raise

    def get_object(self, bucket, key, destination):
        try:
            return self.json("s3api", "get-object", "--bucket", bucket, "--key", key, destination)
        except AwsError as error:
            if "(NoSuchKey)" in str(error):
                return None
            raise

    def read_object(self, bucket, key):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "object.json"
            headers = self.get_object(bucket, key, path)
            return (read_json(path), headers["ETag"]) if headers else (None, None)

    def put_file(self, bucket, key, source, *, immutable=False):
        options = ("--if-none-match", "*") if immutable else ()
        try:
            self.run("s3api", "put-object", "--bucket", bucket, "--key", key, "--body", source, *options)
        except AwsError as error:
            if immutable and "(PreconditionFailed)" in str(error):
                return False
            raise
        return True

    def put_json(self, bucket, key, document, *, immutable=False):
        with tempfile.TemporaryDirectory() as directory:
            file = Path(directory) / "document.json"
            write_json(file, document)
            return self.put_file(bucket, key, file, immutable=immutable)


def free_plan(aws):
    plan = aws.json("freetier", "get-account-plan-state", region="us-east-1")
    if (
        plan.get("accountPlanType") != "FREE"
        or plan.get("accountPlanStatus") != "ACTIVE"
        or plan.get("accountPlanRemainingCredits", {}).get("amount", 0) <= 0
    ):
        raise ValueError("This batch requires an active Free account plan with eligible credits.")
    return {
        "plan_type": plan["accountPlanType"],
        "plan_status": plan["accountPlanStatus"],
        "remaining_credits": plan["accountPlanRemainingCredits"],
        "expiration": plan.get("accountPlanExpirationDate"),
    }


def require_approval(run_id=None):
    if os.environ.get("FLIGHT_AWS_APPROVED") != "1":
        raise ValueError("AWS changes require explicit approval. FLIGHT_AWS_APPROVED is disabled.")
    if run_id is None:
        return
    authorized = os.environ.get("FLIGHT_AWS_APPROVED_RUN_IDS", "").split(",")
    if (
        not 1 <= len(authorized) <= 2
        or len(set(authorized)) != len(authorized)
        or not all(RUN_PATTERN.fullmatch(item) for item in authorized)
        or run_id not in authorized
    ):
        raise ValueError("Set one or two explicitly approved run IDs in FLIGHT_AWS_APPROVED_RUN_IDS.")


def timeout_minutes():
    value = int(os.environ.get("FLIGHT_AWS_TIMEOUT_MINUTES", "70"))
    if not 5 <= value <= MAX_RUNTIME:
        raise ValueError("FLIGHT_AWS_TIMEOUT_MINUTES must be between 5 and 90.")
    return value


def worker_capacity(aws):
    info = aws.json("ec2", "describe-instance-types", "--instance-types", WORKER_TYPE,
                    "--filters", "Name=free-tier-eligible,Values=true")
    if not info["InstanceTypes"]:
        raise ValueError(f"{WORKER_TYPE} is not Free Tier eligible in {aws.region}.")
    offerings = aws.json(
        "ec2", "describe-instance-type-offerings", "--location-type", "availability-zone",
        "--filters", f"Name=instance-type,Values={WORKER_TYPE}",
    )["InstanceTypeOfferings"]
    if not offerings:
        raise ValueError(f"No Availability Zone for {WORKER_TYPE} in {aws.region}.")
    ami = aws.json("ssm", "get-parameter", "--name", AMI_PARAMETER)["Parameter"]["Value"]
    images = aws.json(
        "ec2", "describe-images", "--owners", "099720109477", "--image-ids", ami,
        "--filters", "Name=free-tier-eligible,Values=true", "Name=architecture,Values=x86_64",
    )["Images"]
    if len(images) != 1 or images[0]["RootDeviceName"] != "/dev/sda1":
        raise ValueError("The selected Canonical Ubuntu AMI is not eligible or its root disk differs.")
    return ami, sorted(offer["Location"] for offer in offerings)[0]


def output(stack, key):
    matches = [item["OutputValue"] for item in stack.get("Outputs", []) if item["OutputKey"] == key]
    return matches[0] if len(matches) == 1 else None


def lakehouse_bucket(aws, stack_name):
    stack = aws.stack(stack_name)
    if not stack or stack["StackStatus"] not in ("CREATE_COMPLETE", "UPDATE_COMPLETE"):
        raise ValueError(f"Persistent lakehouse stack {stack_name} is unavailable in {aws.region}.")
    tags = {pair["Key"]: pair["Value"] for pair in stack.get("Tags", [])}
    bucket = output(stack, "BucketName")
    if tags.get("Purpose") != "persistent-lakehouse" or not bucket:
        raise ValueError("This stack is not a V2 persistent lakehouse.")
    return bucket


def preflight(aws):
    plan = free_plan(aws)
    ami, zone = worker_capacity(aws)
    for name in ("lakehouse.yaml", "template.yaml"):
        aws.run("cloudformation", "validate-template", "--template-body", f"file://{HERE / name}")
    return {**plan, "region": aws.region, "worker_instance_type": WORKER_TYPE, "worker_ami": ami, "worker_az": zone}


def create_lakehouse(aws, stack_name):
    require_approval()
    free_plan(aws)
    if aws.stack(stack_name) is None:
        template = HERE / "lakehouse.yaml"
        aws.run("cloudformation", "validate-template", "--template-body", f"file://{template}")
        aws.run(
            "cloudformation", "create-stack", "--stack-name", stack_name, "--template-body", f"file://{template}",
            "--enable-termination-protection", "--timeout-in-minutes", "15", "--tags",
            "Key=Project,Value=flight-analytics", "Key=Purpose,Value=persistent-lakehouse",
        )
        aws.run("cloudformation", "wait", "stack-create-complete", "--stack-name", stack_name)
    return {"bucket": lakehouse_bucket(aws, stack_name), "stack": stack_name}


def source_catalog(raw_dir, periods=None):
    if periods is None:
        periods = set()
        for path in raw_dir.glob("*.csv"):
            if match := SOURCE_PATTERN.fullmatch(path.name):
                year, month = map(int, match.groups())
                periods.add(f"{year:04d}-{month:02d}")
        periods = sorted(periods)
    if not raw_dir.is_dir():
        raise ValueError(f"Raw download directory does not exist: {raw_dir}.")
    sources = select_sources(raw_dir, periods)
    records = []
    for period, path in sorted(sources.items()):
        stat = path.stat()
        checksum = sha256(path)
        final = path.stat()
        if (stat.st_size, stat.st_mtime_ns, stat.st_ino) != (final.st_size, final.st_mtime_ns, final.st_ino):
            raise ValueError(f"Source changed during preflight: {path.name}.")
        records.append({"name": path.name, "period": period, "sha256": checksum, "bytes": stat.st_size})
    return records


def compare_catalog(catalog, latest, pending=None):
    processed = {
        f'{item["year"]:04d}-{item["month"]:02d}': item["sha256"]
        for item in (latest or {}).get("processed_sources", [])
    }
    recovering = set()
    if pending and pending["base_run_id"] == (latest or {}).get("run_id"):
        recovering = set(pending["periods"])
        missing = recovering - {item["period"] for item in catalog}
        if missing:
            raise ValueError("Restore inputs for the interrupted months " + ", ".join(sorted(missing)))
    changed = [item["period"] for item in catalog
               if item["period"] in recovering or processed.get(item["period"]) != item["sha256"]]
    return {
        "latest_run_id": (latest or {}).get("run_id"),
        "changed_periods": changed,
        "unchanged_periods": [item["period"] for item in catalog if item["period"] not in changed],
        "candidate_hash": hashlib.sha256(json.dumps(catalog, sort_keys=True).encode()).hexdigest(),
    }


def stage_key(run_id):
    return f"staging/runs/{run_id}/manifest.json"


def raw_key(item):
    year, month = item["period"].split("-")
    return f'raw/year={year}/month={month}/{item["sha256"]}/{item["name"]}.gz'


def stage(aws, bucket, run_id, raw_dir, periods):
    require_approval(run_id)
    free_plan(aws)
    latest, _ = aws.read_object(bucket, LATEST_KEY)
    pending, _ = aws.read_object(bucket, PENDING_KEY)
    catalog = source_catalog(raw_dir, periods)
    plan = compare_catalog(catalog, latest, pending)
    previous, _ = aws.read_object(bucket, stage_key(run_id))
    if previous:
        if previous["candidate_hash"] != plan["candidate_hash"]:
            raise ValueError("This run ID already has a different input manifest. Use another approved ID.")
        return {**plan, "run_id": run_id, "staged": True}
    if not plan["changed_periods"]:
        return {**plan, "run_id": run_id, "staged": False}

    input_files = [item for item in catalog if item["period"] in plan["changed_periods"]]
    urls_path = os.environ.get("FLIGHT_SOURCE_URLS_FILE")
    urls = read_json(Path(urls_path)) if urls_path else {}
    with tempfile.TemporaryDirectory() as directory:
        work = Path(directory)
        code_digest, git_commit = archive_code(work / "code.tar.gz")
        aws.put_file(bucket, f"staging/runs/{run_id}/code-{code_digest}.tar.gz", work / "code.tar.gz", immutable=True)
        for item in input_files:
            item["object_key"] = raw_key(item)
            source_url = urls.get(item["period"]) or urls.get(item["name"])
            if source_url:
                item["source_url"] = source_url
            size, checksum = gzip_source(raw_dir / item["name"], work / "input.csv.gz")
            if (size, checksum) != (item["bytes"], item["sha256"]):
                raise ValueError(f"Source changed before upload: {item['name']}.")
            aws.put_file(bucket, item["object_key"], work / "input.csv.gz", immutable=True)
    document = {
        "schema_version": 2, "run_id": run_id, "periods": plan["changed_periods"],
        "input_files": input_files, "created_at": utc_now(), "code_sha256": code_digest,
        "project_git_commit": git_commit, **plan,
    }
    if not aws.put_json(bucket, stage_key(run_id), document, immutable=True):
        previous, _ = aws.read_object(bucket, stage_key(run_id))
        if not previous or previous["candidate_hash"] != document["candidate_hash"]:
            raise ValueError("Another process staged a different snapshot under this run ID.")
    return {**plan, "run_id": run_id, "staged": True}


def status_for(aws, bucket, run_id):
    status, _ = aws.read_object(bucket, f"reports/{run_id}/status.json")
    if status is not None:
        if status.get("run_id") != run_id or status.get("status") not in ("succeeded", "failed"):
            raise ValueError("The batch published invalid status metadata.")
        return status
    latest, _ = aws.read_object(bucket, LATEST_KEY)
    if latest and latest.get("run_id") == run_id and latest.get("status") == "succeeded":
        return {"run_id": run_id, "status": "succeeded"}
    return None


def owned_stack(aws, worker_stack, lakehouse_stack, run_id):
    stack = aws.stack(worker_stack)
    if stack:
        tags = {pair["Key"]: pair["Value"] for pair in stack.get("Tags", [])}
        if tags.get("LakehouseStack") != lakehouse_stack or tags.get("BatchRun") != run_id:
            raise ValueError("Worker stack tags do not match this batch. No resources were changed.")
    return stack


def reserve_writer(aws, bucket, intent):
    if aws.put_json(bucket, LOCK_KEY, intent, immutable=True):
        return
    holder, _ = aws.read_object(bucket, LOCK_KEY)
    if not holder or (holder["worker_stack"], holder["run_id"]) != (intent["worker_stack"], intent["run_id"]):
        raise ValueError("Another run owns the writer lock. Wait for that worker to be cleaned up.")
    if holder["timeout_minutes"] != intent["timeout_minutes"]:
        raise ValueError("The worker timeout cannot change after the writer is reserved.")


def start(aws, bucket, lakehouse_stack, worker_stack, run_id):
    current = status_for(aws, bucket, run_id)
    if current:
        return current
    existing = owned_stack(aws, worker_stack, lakehouse_stack, run_id)
    if existing:
        return {"run_id": run_id, "worker_stack": worker_stack, "status": existing["StackStatus"]}

    require_approval(run_id)
    free_plan(aws)
    timeout = timeout_minutes()
    staged, _ = aws.read_object(bucket, stage_key(run_id))
    if not staged or not staged.get("input_files"):
        raise ValueError("Stage changed inputs before starting this worker.")
    ami, zone = worker_capacity(aws)
    template = HERE / "template.yaml"
    aws.run("cloudformation", "validate-template", "--template-body", f"file://{template}")
    intent = {
        "run_id": run_id, "worker_stack": worker_stack,
        "started_epoch": int(time.time()), "timeout_minutes": timeout,
    }
    reserve_writer(aws, bucket, intent)
    latest, _ = aws.read_object(bucket, LATEST_KEY)
    if staged["latest_run_id"] != (latest or {}).get("run_id"):
        raise ValueError("Another batch published since staging. Clean up this reservation and stage again with a fresh ID.")
    pending, _ = aws.read_object(bucket, PENDING_KEY)
    if pending and pending["base_run_id"] == staged["latest_run_id"]:
        missing = set(pending["periods"]) - set(staged["periods"])
        if missing:
            raise ValueError("Restage the interrupted months " + ", ".join(sorted(missing)))
    if not aws.put_json(bucket, f"reports/{run_id}/launch.json", intent, immutable=True):
        existing = owned_stack(aws, worker_stack, lakehouse_stack, run_id)
        if existing:
            return {"run_id": run_id, "worker_stack": worker_stack, "status": existing["StackStatus"]}
        raise ValueError("This approved run ID has already attempted launch. Inspect and clean it up before retrying with a fresh ID.")
    aws.put_json(bucket, PENDING_KEY, {
        "base_run_id": staged["latest_run_id"], "periods": staged["periods"], "worker_run_id": run_id,
    })
    aws.run(
        "cloudformation", "create-stack", "--stack-name", worker_stack, "--template-body", f"file://{template}",
        "--capabilities", "CAPABILITY_IAM", "--timeout-in-minutes", "15", "--client-request-token", run_id,
        "--tags", f"Key=LakehouseStack,Value={lakehouse_stack}", f"Key=BatchRun,Value={run_id}",
        "Key=Project,Value=flight-analytics",
        "--parameters", f"ParameterKey=LakehouseBucket,ParameterValue={bucket}",
        f"ParameterKey=RunId,ParameterValue={run_id}", f"ParameterKey=WorkerAmi,ParameterValue={ami}",
        f"ParameterKey=WorkerAz,ParameterValue={zone}", f"ParameterKey=TimeoutMinutes,ParameterValue={timeout}",
    )
    return {"run_id": run_id, "worker_stack": worker_stack, "status": "launch_requested"}


def wait_for_worker(aws, bucket, lakehouse_stack, worker_stack, run_id):
    launch, _ = aws.read_object(bucket, f"reports/{run_id}/launch.json")
    deadline = (launch or {}).get("started_epoch", int(time.time())) + 60 * (
        (launch or {}).get("timeout_minutes", MAX_RUNTIME) + 15
    )
    while True:
        status = status_for(aws, bucket, run_id)
        if status:
            if status["status"] != "succeeded":
                raise ValueError(f"Batch {run_id} failed. Its log is under reports/{run_id}/run.log.gz.")
            return status
        stack = owned_stack(aws, worker_stack, lakehouse_stack, run_id)
        if not stack or stack["StackStatus"].startswith(("ROLLBACK", "DELETE", "CREATE_FAILED")):
            raise ValueError(f"The worker did not complete. Inspect CloudFormation events for {worker_stack}.")
        instance_id = output(stack, "WorkerInstanceId")
        if instance_id:
            details = aws.json("ec2", "describe-instances", "--instance-ids", instance_id)
            instance = details["Reservations"][0]["Instances"][0]
            if instance["State"]["Name"] in ("terminated", "stopped", "shutting-down", "stopping"):
                status = status_for(aws, bucket, run_id)
                if not status or status["status"] != "succeeded":
                    raise ValueError(f"The worker shut down without a successful release for {run_id}. Check its console or report log.")
                return status
        if time.time() >= deadline:
            raise ValueError("The batch completion deadline passed. Run cleanup to reclaim temporary resources.")
        time.sleep(20)


def fetch(aws, bucket, run_id, destination):
    if not destination.parent.is_dir():
        raise ValueError("The destination's parent directory does not exist.")
    if destination.is_dir():
        summary = read_json(destination / "run.json")
        remote, _ = aws.read_object(bucket, f"releases/{run_id}/run.json")
        if remote != summary or summary.get("run_id") != run_id:
            raise ValueError("The existing destination is not the verified release for this run.")
        verify_release(destination)
        return {"run_id": run_id, "release": str(destination)}
    if destination.exists() or destination.is_symlink():
        raise ValueError("The destination is already occupied.")
    status = status_for(aws, bucket, run_id)
    if not status or status["status"] != "succeeded":
        raise ValueError("This batch has no successful persisted release.")
    with tempfile.TemporaryDirectory(dir=destination.parent) as directory:
        payload = Path(directory) / "release"
        payload.mkdir()
        summary_path = payload / "run.json"
        if not aws.get_object(bucket, f"releases/{run_id}/run.json", summary_path):
            raise ValueError("The successful batch is missing its release document.")
        summary = read_json(summary_path)
        if summary.get("run_id") != run_id or summary.get("status") != "succeeded":
            raise ValueError("The release document does not match the successful run.")
        verify_paths = V2_OUTPUT_PATHS
        if set(summary.get("outputs", {})) != set(verify_paths):
            raise ValueError("The V2 release does not specify all seven analytical tables.")
        for name in verify_paths:
            path = payload / name
            path.parent.mkdir(parents=True, exist_ok=True)
            if not aws.get_object(bucket, f"releases/{run_id}/{name}", path):
                raise ValueError(f"The release is missing {name}.")
        if not aws.get_object(bucket, f"reports/{run_id}/run.log.gz", payload / "run.log.gz"):
            raise ValueError("The release is missing its audit log.")
        verify_release(payload)
        payload.rename(destination)
    return {"run_id": run_id, "release": str(destination)}


def cleanup(aws, bucket, lakehouse_stack, worker_stack, run_id):
    stack = owned_stack(aws, worker_stack, lakehouse_stack, run_id)
    if stack:
        stack_arn = stack["StackId"]
        if stack["StackStatus"] != "DELETE_IN_PROGRESS":
            aws.run("cloudformation", "delete-stack", "--stack-name", stack_arn)
        aws.run("cloudformation", "wait", "stack-delete-complete", "--stack-name", stack_arn)
    holder, etag = aws.read_object(bucket, LOCK_KEY)
    released = False
    if holder and (holder.get("run_id"), holder.get("worker_stack")) == (run_id, worker_stack):
        aws.run("s3api", "delete-object", "--bucket", bucket, "--key", LOCK_KEY, "--if-match", etag)
        released = True
    return {"run_id": run_id, "worker_removed": bool(stack), "lock_released": released}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("kind", choices=("lakehouse", "batch"))
    parser.add_argument("region")
    parser.add_argument("lakehouse_stack")
    parser.add_argument("action_or_run_id")
    parser.add_argument("arguments", nargs="*")
    args = parser.parse_args()
    try:
        if not REGION_PATTERN.fullmatch(args.region) or not STACK_PATTERN.fullmatch(args.lakehouse_stack):
            raise ValueError("Provide a valid AWS Region and CloudFormation lakehouse stack name.")
        aws = Aws(args.region)
        if args.kind == "lakehouse":
            if args.arguments:
                raise ValueError("Lakehouse commands do not take extra arguments.")
            actions = {
                "preflight": lambda: preflight(aws),
                "create": lambda: create_lakehouse(aws, args.lakehouse_stack),
                "describe": lambda: {"bucket": lakehouse_bucket(aws, args.lakehouse_stack)},
            }
            if args.action_or_run_id not in actions:
                raise ValueError("Use lakehouse.sh REGION STACK preflight|create|describe.")
            result = actions[args.action_or_run_id]()
        else:
            run_id = args.action_or_run_id
            if not RUN_PATTERN.fullmatch(run_id) or not args.arguments:
                raise ValueError("Use a run ID of up to 40 lower-case letters, digits, and hyphens.")
            worker_stack = f"{args.lakehouse_stack}-worker-{run_id}"
            if not STACK_PATTERN.fullmatch(worker_stack):
                raise ValueError("The lakehouse stack name is too long to derive a worker stack name.")
            action, *extra = args.arguments
            bucket = lakehouse_bucket(aws, args.lakehouse_stack)
            if action in ("plan", "stage") and len(extra) <= 1:
                raw = Path(os.environ.get("FLIGHT_RAW_DIR", ROOT / "data" / "raw"))
                periods = month_keys(extra[0]) if extra else None
                if action == "plan":
                    latest, _ = aws.read_object(bucket, LATEST_KEY)
                    pending, _ = aws.read_object(bucket, PENDING_KEY)
                    result = compare_catalog(source_catalog(raw, periods), latest, pending)
                else:
                    result = stage(aws, bucket, run_id, raw, periods)
            elif action == "fetch" and len(extra) == 1:
                result = fetch(aws, bucket, run_id, Path(extra[0]))
            elif action in ("start", "wait", "cleanup") and not extra:
                operation = {"start": start, "wait": wait_for_worker, "cleanup": cleanup}[action]
                result = operation(aws, bucket, args.lakehouse_stack, worker_stack, run_id)
            else:
                raise ValueError("Use batch.sh REGION STACK RUN_ID plan|stage|start|wait|fetch|cleanup.")
        print(json.dumps(result, sort_keys=True))
    except (ValueError, KeyError, OSError, AwsError) as error:
        parser.exit(1, f"{error}\n")


if __name__ == "__main__":
    main()
