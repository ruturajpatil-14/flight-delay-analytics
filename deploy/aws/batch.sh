#!/usr/bin/env bash
set -Eeuo pipefail

usage() {
  cat <<'HELP'
Usage: deploy/aws/batch.sh REGION STACK COMMAND [ARGUMENT]

  preflight                 Check authenticated access, Free Plan eligibility, and the template.
  create RUN_ID             Create the private staging bucket. The worker stays disabled.
  upload YYYY-MM:YYYY-MM    Stage the selected BTS files and a code archive. A list also works.
  start                     Add the temporary worker after the staged files are available.
  status                    Read stack status and any published completion record.
  fetch DESTINATION         Download and verify the completed release into a new directory.
  console                   Show EC2 console output if the worker starts without a result.
  cleanup DESTINATION       Delete this run's stack and bucket after checking the local archive.
  cleanup --discard-incomplete RUN_ID
                            Explicitly discard this run when no completion record exists.

Use AWS_PROFILE to select your configured identity. The Region must match your AWS project.
Set FLIGHT_RAW_DIR to use a different local input directory. Otherwise uses data/raw.
HELP
}

fail() {
  echo "$*" >&2
  exit 1
}

if [ "$#" -eq 0 ] || [ "$1" = "--help" ]; then
  usage
  exit 0
fi
if [ "$#" -lt 3 ]; then
  usage >&2
  exit 2
fi
region=$1
stack=$2
action=$3
shift 3

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
project_dir="$(cd "$script_dir/../.." && pwd)"
template="$script_dir/template.yaml"
reporter="$script_dir/run_artifacts.py"
[[ "$region" =~ ^[a-z]{2}(-[a-z]+)+-[0-9]+$ ]] || fail "Use a valid AWS Region code."
[[ "$stack" =~ ^[A-Za-z][A-Za-z0-9-]{0,127}$ ]] || fail "Use a valid CloudFormation stack name."
command -v aws >/dev/null || fail "AWS CLI v2 must be installed and authenticated before running this command."
command -v python3 >/dev/null || fail "Python 3.11 or later is required."
python3 -c 'import sys; sys.exit(sys.version_info < (3, 11))' || fail "Python 3.11 or later is required."

aws_region() {
  aws --no-cli-pager --region "$region" "$@"
}

require_access() {
  aws_region sts get-caller-identity --query Arn --output text >/dev/null ||
    fail "AWS credentials are unavailable or expired. Authenticate to the intended AWS project before retrying."
}

free_plan() {
  # The Free Tier API's documented commercial endpoint is in us-east-1.
  plan="$(aws --no-cli-pager --region us-east-1 freetier get-account-plan-state --output json)" ||
    fail "Could not verify billing plan. Use a current AWS CLI and a profile with freetier:GetAccountPlanState."
  if ! python3 -c '
import json, sys
plan = json.load(sys.stdin)
sys.exit(not (
    plan.get("accountPlanType") == "FREE"
    and plan.get("accountPlanStatus") == "ACTIVE"
    and plan.get("accountPlanRemainingCredits", {}).get("amount", 0) > 0
))
' <<< "$plan" 2>/dev/null; then
    fail "This batch requires an active AWS Free account plan with remaining credits. No resources were created."
  fi
}

check_instance_type() {
  instance="$(aws_region ec2 describe-instance-types --instance-types m7i-flex.large \
    --filters Name=free-tier-eligible,Values=true --query 'InstanceTypes[0].InstanceType' --output text)"
  [ "$instance" = "m7i-flex.large" ] ||
    fail "m7i-flex.large is not marked Free Tier eligible in the selected AWS Region."
}

check_worker() {
  check_instance_type
  az="$(aws_region ec2 describe-instance-type-offerings --location-type availability-zone \
    --filters Name=instance-type,Values=m7i-flex.large \
    --query 'InstanceTypeOfferings[0].Location' --output text)"
  [ -n "$az" ] && [ "$az" != "None" ] ||
    fail "No Availability Zone offers m7i-flex.large in the selected AWS Region."
  ami="$(aws_region ssm get-parameter \
    --name /aws/service/canonical/ubuntu/server/noble/stable/current/amd64/hvm/ebs-gp3/ami-id \
    --query Parameter.Value --output text)"
  check_ami "$ami"
}

check_ami() {
  local image_id=$1
  local image_details eligible_image root_device
  [[ "$image_id" =~ ^ami-[a-f0-9]+$ ]] || fail "Canonical did not return a valid Ubuntu AMI."
  image_details="$(aws_region ec2 describe-images --owners 099720109477 --image-ids "$image_id" \
    --filters Name=architecture,Values=x86_64 Name=free-tier-eligible,Values=true \
    --query 'Images[0].[ImageId,RootDeviceName]' --output text)"
  read -r eligible_image root_device <<< "$image_details"
  [ "$eligible_image" = "$image_id" ] ||
    fail "The selected Canonical Ubuntu AMI is not marked Free Tier eligible in $region."
  [ "$root_device" = "/dev/sda1" ] ||
    fail "The AMI root device does not match the worker's encrypted EBS mapping."
}

validate_template() {
  aws_region cloudformation validate-template --template-body "file://$template" >/dev/null
}

output_value() {
  aws_region cloudformation describe-stacks --stack-name "$stack" \
    --query "Stacks[0].Outputs[?OutputKey=='$1'].OutputValue | [0]" --output text
}

parameter_value() {
  aws_region cloudformation describe-stacks --stack-name "$stack" \
    --query "Stacks[0].Parameters[?ParameterKey=='$1'].ParameterValue | [0]" --output text
}

find_run() {
  bucket="$(output_value BucketName)"
  run_id="$(output_value RunIdentifier)"
  [[ "$bucket" != "None" && -n "$bucket" && "$run_id" =~ ^[A-Za-z0-9][A-Za-z0-9_-]{0,62}$ ]] ||
    fail "The specified stack has no staged run. Check its Region and state."
  prefix="runs/$run_id"
  s3_uri="s3://$bucket/$prefix"
}

object_exists() {
  local result
  result="$(aws_region s3api list-objects-v2 --bucket "$bucket" --prefix "$1" \
    --max-keys 1 --query 'Contents[0].Key' --output text)" || return 2
  [ "$result" = "$1" ]
}

inventory_bucket() {
  local directory=$1
  mkdir -p "$directory"
  aws_region s3api list-object-versions --bucket "$bucket" --expected-bucket-owner "$account" \
    --output json > "$directory/versions.json"
  aws_region s3api list-multipart-uploads --bucket "$bucket" --expected-bucket-owner "$account" \
    --output json > "$directory/uploads.json"
  python3 "$reporter" cleanup-inventory "$directory" "$bucket" "$account" "$run_id"
}

cleanup_batch() {
  [ "$#" -ge 1 ] || fail "cleanup requires the verified archive, or --discard-incomplete RUN_ID."
  find_run
  local account stack_id owned_bucket bucket_run archive code result request
  account="$(aws_region sts get-caller-identity --query Account --output text)"
  [[ "$account" =~ ^[0-9]{12}$ ]] || fail "Could not determine the bucket owner's AWS account."
  stack_id="$(aws_region cloudformation describe-stacks --stack-name "$stack" \
    --query 'Stacks[0].StackId' --output text)"
  owned_bucket="$(aws_region cloudformation describe-stack-resource --stack-name "$stack_id" \
    --logical-resource-id BatchBucket --query StackResourceDetail.PhysicalResourceId --output text)"
  [ "$bucket" = "$owned_bucket" ] || fail "The bucket is not the stated stack's staging resource."
  bucket_run="$(aws_region s3api get-bucket-tagging --bucket "$bucket" --expected-bucket-owner "$account" \
    --query "TagSet[?Key=='BatchRun'].Value | [0]" --output text)"
  [ "$bucket_run" = "$run_id" ] || fail "The bucket's ownership tag does not match this batch."

  working="$(mktemp -d)"
  # The function runs in a subshell and its EXIT trap owns this temporary directory.
  trap 'rm -rf -- "$working"' EXIT
  if [ "$1" = "--discard-incomplete" ]; then
    [ "$#" -eq 2 ] && [ "$2" = "$run_id" ] || fail "Provide the exact run ID to discard."
    if object_exists "$prefix/results/run.json"; then
      fail "This run has a completion record. Fetch the result before cleanup."
    elif [ "$?" -ne 1 ]; then
      fail "Could not check the staged completion record."
    fi
  else
    [ "$#" -eq 1 ] || fail "cleanup accepts exactly one local archive."
    archive=$1
    [ -d "$archive" ] || fail "Local archive directory is missing: $archive"
    aws_region s3api get-object --bucket "$bucket" --expected-bucket-owner "$account" \
      --key "$prefix/results/run.json" "$working/remote-run.json" >/dev/null
    cmp -s "$working/remote-run.json" "$archive/run.json" ||
      fail "Local archive does not match the exact published completion record."
    code="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["status"])' "$archive/run.json")"
    case "$code" in
      succeeded) python3 "$reporter" verify-release "$archive" ;;
      failed) python3 "$reporter" verify-log "$archive" ;;
      *) fail "The batch status does not permit cleanup." ;;
    esac
  fi

  inventory_bucket "$working/before"
  printf 'Removing stack %s and the verified retained bucket %s.\n' "$stack" "$bucket"
  aws_region cloudformation delete-stack --stack-name "$stack_id"
  aws_region cloudformation wait stack-delete-complete --stack-name "$stack_id"
  # Read a fresh object inventory after the worker and its instance role are gone.
  inventory_bucket "$working/after"
  for request in "$working/after/"abort-*.json; do
    [ -f "$request" ] || continue
    aws_region s3api abort-multipart-upload --cli-input-json "file://$request"
  done
  for request in "$working/after/"delete-*.json; do
    [ -f "$request" ] || continue
    result="$(aws_region s3api delete-objects --bucket "$bucket" --expected-bucket-owner "$account" \
      --delete "file://$request" --query Errors --output json)"
    python3 -c 'import json,sys; sys.exit(bool(json.load(sys.stdin)))' <<< "$result" ||
      fail "S3 reported object deletion errors. The retained bucket $bucket was not deleted."
  done
  aws_region s3api delete-bucket --bucket "$bucket" --expected-bucket-owner "$account"
  printf 'Deleted stack %s and staging bucket %s for run %s.\n' "$stack" "$bucket" "$run_id"
}

require_access
case "$action" in
  preflight)
    [ "$#" -eq 0 ] || fail "preflight does not take arguments."
    free_plan
    check_worker
    validate_template
    printf 'Free Plan verified. %s uses %s and %s in %s. Template accepted.\n' "$region" "$instance" "$ami" "$az"
    ;;
  create)
    [ "$#" -eq 1 ] && [[ "$1" =~ ^[A-Za-z0-9][A-Za-z0-9_-]{0,62}$ ]] ||
      fail "create requires a run ID of 1–63 letters, digits, underscores or hyphens."
    free_plan
    check_worker
    validate_template
    aws_region cloudformation create-stack --stack-name "$stack" --template-body "file://$template" \
      --capabilities CAPABILITY_IAM \
      --parameters "ParameterKey=RunId,ParameterValue=$1" "ParameterKey=WorkerAmi,ParameterValue=$ami" \
      "ParameterKey=WorkerAz,ParameterValue=$az" "ParameterKey=RunWorker,ParameterValue=false" \
      --query StackId --output text
    aws_region cloudformation wait stack-create-complete --stack-name "$stack"
    find_run
    printf 'Staging bucket is ready at %s. The worker is disabled.\n' "$s3_uri"
    ;;
  upload)
    [ "$#" -eq 1 ] || fail "upload requires the exact expected month range or comma-separated months."
    free_plan
    find_run
    [ "$(parameter_value RunWorker)" = "false" ] || fail "This stack has already enabled its worker."
    if object_exists "$prefix/inputs/manifest.json"; then
      fail "The input manifest is already committed for this run."
    elif [ "$?" -ne 1 ]; then
      fail "Could not check the staging bucket before upload."
    fi
    stage="$(mktemp -d)"
    trap 'rm -rf -- "$stage"' EXIT
    python3 "$reporter" prepare "$stage" "${FLIGHT_RAW_DIR:-$project_dir/data/raw}" "$run_id" "$1"
    aws_region s3 cp "$stage/code.tar.gz" "$s3_uri/inputs/code.tar.gz" --only-show-errors
    for source in "$stage/raw/"*.csv.gz; do
      echo "Uploading $(basename "$source")"
      aws_region s3 cp "$source" "$s3_uri/inputs/raw/$(basename "$source")" --only-show-errors
    done
    aws_region s3api put-object --bucket "$bucket" --key "$prefix/inputs/manifest.json" \
      --body "$stage/manifest.json" --content-type application/json --if-none-match '*' >/dev/null
    printf 'Committed input manifest for %s.\n' "$run_id"
    ;;
  start)
    [ "$#" -eq 0 ] || fail "start does not take arguments."
    free_plan
    find_run
    [ "$(parameter_value RunWorker)" = "false" ] || fail "This stack already enabled its one-shot worker."
    object_exists "$prefix/inputs/manifest.json" || fail "Upload the full input manifest before starting."
    check_instance_type
    check_ami "$(parameter_value WorkerAmi)"
    az="$(parameter_value WorkerAz)"
    offered="$(aws_region ec2 describe-instance-type-offerings --location-type availability-zone \
      --filters Name=instance-type,Values=m7i-flex.large "Name=location,Values=$az" \
      --query 'InstanceTypeOfferings[0].Location' --output text)"
    [ "$offered" = "$az" ] || fail "The staged worker type is not currently offered in $az."
    validate_template
    aws_region cloudformation update-stack --stack-name "$stack" --template-body "file://$template" \
      --capabilities CAPABILITY_IAM \
      --parameters ParameterKey=RunId,UsePreviousValue=true ParameterKey=WorkerAmi,UsePreviousValue=true \
      ParameterKey=WorkerAz,UsePreviousValue=true ParameterKey=RunWorker,ParameterValue=true \
      --query StackId --output text
    aws_region cloudformation wait stack-update-complete --stack-name "$stack"
    printf 'Worker %s launched. Check status until the batch publishes its completion record.\n' "$(output_value WorkerInstanceId)"
    ;;
  status)
    [ "$#" -eq 0 ] || fail "status does not take arguments."
    find_run
    aws_region cloudformation describe-stacks --stack-name "$stack" --query 'Stacks[0].StackStatus' --output text
    worker="$(output_value WorkerInstanceId)"
    if [ "$worker" != "None" ]; then
      aws_region ec2 describe-instances --instance-ids "$worker" \
        --query 'Reservations[0].Instances[0].State.Name' --output text
    fi
    if object_exists "$prefix/results/run.json"; then
      aws_region s3 cp "$s3_uri/results/run.json" - --only-show-errors
    elif [ "$?" -eq 1 ]; then
      echo "Run $run_id has not published a completion record."
    else
      fail "Could not check the result object."
    fi
    ;;
  fetch)
    [ "$#" -eq 1 ] || fail "fetch requires the destination directory."
    find_run
    destination=$1
    [ ! -e "$destination" ] && [ ! -L "$destination" ] || fail "Destination already exists: $destination"
    [ -d "$(dirname "$destination")" ] || fail "Create the destination's parent directory first."
    object_exists "$prefix/results/run.json" || fail "This run has no completion record yet. Check status or console output."
    bundle="$(mktemp -d "$(dirname "$destination")/.flight-release.XXXXXXXX")"
    trap 'rm -rf -- "$bundle"' EXIT
    aws_region s3 cp "$s3_uri/results/run.json" "$bundle/run.json" --only-show-errors
    aws_region s3 cp "$s3_uri/results/run.log.gz" "$bundle/run.log.gz" --only-show-errors
    python3 "$reporter" verify-log "$bundle"
    gzip -t "$bundle/run.log.gz"
    status="$(python3 -c '
import json, sys
with open(sys.argv[1], encoding="utf-8") as stream:
    document = json.load(stream)
if document.get("run_id") != sys.argv[2]:
    sys.exit("The completion marker belongs to another run.")
print(document["status"])
' "$bundle/run.json" "$run_id")"
    if [ "$status" = "succeeded" ]; then
      for name in airline_delay delay_reason departure_hour airport_hotspots route_hotspots; do
        aws_region s3 cp "$s3_uri/results/$name.csv" "$bundle/$name.csv" --only-show-errors
      done
      python3 "$reporter" verify-release "$bundle"
    fi
    mv -- "$bundle" "$destination"
    if [ "$status" != "succeeded" ]; then
      fail "The batch failed. Logs and run status are in $destination."
    fi
    printf 'Verified five release files in %s.\n' "$destination"
    ;;
  cleanup)
    (cleanup_batch "$@")
    ;;
  console)
    [ "$#" -eq 0 ] || fail "console does not take arguments."
    worker="$(output_value WorkerInstanceId)"
    [ "$worker" != "None" ] || fail "No worker instance was recorded for this stack."
    aws_region ec2 get-console-output --instance-id "$worker" --latest --query Output --output text
    ;;
  *)
    usage >&2
    exit 2
    ;;
esac
