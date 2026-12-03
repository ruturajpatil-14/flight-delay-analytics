#!/usr/bin/env bash
set -euo pipefail
script_dir=$(cd "$(dirname "$0")" && pwd)
if [ "$#" -eq 0 ] || [ "$1" = "--help" ]; then
  cat <<'USAGE'
Usage: deploy/aws/batch.sh REGION LAKEHOUSE_STACK RUN_ID COMMAND [ARGUMENT]

  plan [MONTHS]   Compare local source checksums with the latest validated AWS release.
  stage [MONTHS]  Upload changed source files and freeze the run manifest.
  start           Launch one explicitly approved and time-limited worker.
  wait            Wait for a validated release or an actual worker failure.
  fetch PATH      Download the verified release and audit log, even after cleanup.
  cleanup         Remove this run's temporary worker and release only its writer lock.

Use YYYY-MM:YYYY-MM or a comma-separated month list. The default scans all recognized
files in FLIGHT_RAW_DIR (data/raw by default). See the cloud runbook for approvals.
USAGE
  exit 0
fi
project_dir=$(cd "$script_dir/../.." && pwd)
export PYTHONPATH="$project_dir${PYTHONPATH:+:$PYTHONPATH}"
exec python3 -m deploy.aws.cloud_batch batch "$@"
