#!/usr/bin/env bash
set -euo pipefail
script_dir=$(cd "$(dirname "$0")" && pwd)
if [ "$#" -eq 0 ] || [ "$1" = "--help" ]; then
  printf '%s\n' 'Usage: deploy/aws/lakehouse.sh REGION STACK preflight|create|describe'
  exit 0
fi
project_dir=$(cd "$script_dir/../.." && pwd)
export PYTHONPATH="$project_dir${PYTHONPATH:+:$PYTHONPATH}"
exec python3 -m deploy.aws.cloud_batch lakehouse "$@"
