#!/usr/bin/env bash
set -Eeuo pipefail

if [ "$#" -ne 5 ] || [ ! -s "$3/input.json" ]; then
  echo "Worker requires a staged CloudFormation batch." >&2
  exit 2
fi
bucket=$1
run_id=$2
batch_dir=$3
started=$4
ami=$5
manifest="$batch_dir/input.json"
raw_dir="$batch_dir/raw"
output_dir="$batch_dir/output"
mkdir "$raw_dir" "$output_dir"

python3 - "$manifest" "$run_id" "$batch_dir/source-urls.json" <<'PY' > "$batch_dir/staged-files"
from pathlib import Path
import sys
from deploy.aws.run_artifacts import read_inputs, write_json
manifest, run_id, url_path = sys.argv[1:]
stage = read_inputs(Path(manifest), run_id)
for item in stage["input_files"]:
    print(f'{item["name"]}\t{item["object_key"]}')
write_json(Path(url_path), {i["name"]: i["source_url"] for i in stage["input_files"] if i.get("source_url")})
PY

while IFS=$'\t' read -r name object_key; do
  echo "Downloading $name"
  aws s3 cp "s3://$bucket/$object_key" "$batch_dir/input.csv.gz" --only-show-errors
  gzip -dc "$batch_dir/input.csv.gz" > "$raw_dir/$name"
  rm "$batch_dir/input.csv.gz"
done < "$batch_dir/staged-files"
python3 -m deploy.aws.run_artifacts verify-input "$manifest" "$run_id" "$raw_dir"

apt-get -o DPkg::Lock::Timeout=120 install -y --no-install-recommends openjdk-21-jre-headless python3-venv
java -version
python3 -m venv .venv
.venv/bin/python -m pip install --no-input -r requirements.txt
export PYTHONUNBUFFERED=1
.venv/bin/python run_pipeline.py --incremental --raw-dir "$raw_dir" \
  --lakehouse-root "s3://$bucket" --output-dir "$output_dir" \
  --route-output-dir "$output_dir/route_explorer" --result-file "$batch_dir/pipeline.json" \
  --source-urls-json "$batch_dir/source-urls.json"
.venv/bin/python -m deploy.aws.run_artifacts cloud-release \
  "$manifest" "$batch_dir/pipeline.json" "$output_dir" "$batch_dir/run.json" "$run_id" "$started" "$ami"

for name in airline_delay delay_reason departure_hour airport_hotspots route_hotspots; do
  aws s3 cp "$output_dir/$name.csv" "s3://$bucket/releases/$run_id/$name.csv" --only-show-errors
done
for name in route_departure_hour route_delay_reason; do
  file="route_explorer/$name.csv"
  aws s3 cp "$output_dir/$file" "s3://$bucket/releases/$run_id/$file" --only-show-errors
done
echo "Seven validated analytical files uploaded. Publishing run completion."
