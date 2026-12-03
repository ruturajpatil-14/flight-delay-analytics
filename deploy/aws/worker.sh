#!/usr/bin/env bash
set -Eeuo pipefail

if [ "$#" -ne 5 ] || [ ! -s "$3/input-manifest.json" ]; then
  echo "Worker requires a staged CloudFormation batch." >&2
  exit 2
fi
bucket=$1
run_id=$2
batch_dir=$3
started=$4
ami=$5
manifest="$batch_dir/input-manifest.json"
prefix="s3://$bucket/runs/$run_id"
mkdir -p data/raw

python3 -m deploy.aws.run_artifacts inputs "$manifest" "$run_id" > "$batch_dir/input-names"
while IFS= read -r name; do
  echo "Downloading $name"
  aws s3 cp "$prefix/inputs/raw/$name.gz" "$batch_dir/input.csv.gz" --only-show-errors
  gzip -dc "$batch_dir/input.csv.gz" > "data/raw/$name"
  rm "$batch_dir/input.csv.gz"
done < "$batch_dir/input-names"
python3 -m deploy.aws.run_artifacts verify-input "$manifest" "$run_id" data/raw

apt-get -o DPkg::Lock::Timeout=120 install -y --no-install-recommends openjdk-21-jre-headless python3-venv
java -version
python3 -m venv .venv
.venv/bin/python -m pip install --no-input -r requirements.txt
export PYTHONUNBUFFERED=1
pipeline_started=$SECONDS
.venv/bin/python run_pipeline.py
pipeline_seconds=$((SECONDS - pipeline_started))
.venv/bin/python -m deploy.aws.run_artifacts snapshot \
  "$manifest" "$batch_dir/run.json" "$run_id" "$started" "$pipeline_seconds" "$ami"

for name in airline_delay delay_reason departure_hour airport_hotspots route_hotspots; do
  aws s3 cp "output/$name.csv" "$prefix/results/$name.csv" --only-show-errors
done
echo "Five verified release files uploaded. Publishing run completion metadata."
