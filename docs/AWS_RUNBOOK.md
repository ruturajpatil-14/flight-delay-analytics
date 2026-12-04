# AWS execution and cleanup

The two CloudFormation stacks have separate lifecycles. The persistent stack contains the private S3 bucket and requires approval once before creation. Each approved batch gets a temporary EC2 worker stack. The worker uses an instance role and S3A. The launcher verifies the Free account plan and uses a per-lakehouse S3 conditional writer lock.

## Before provisioning

Run the preflight from an authenticated AWS CLI v2 session. Check the AWS cost summary and obtain approval for the persistent bucket and the planned run IDs.

```bash
export AWS_PROFILE=flight-analytics
export FLIGHT_AWS_REGION=ap-south-1
export FLIGHT_LAKEHOUSE_STACK=flight-analytics-v2-lakehouse
deploy/aws/lakehouse.sh "$FLIGHT_AWS_REGION" "$FLIGHT_LAKEHOUSE_STACK" preflight
```

After approval, enable cloud execution in the local scheduler environment. The plan supports an allowlist of at most two named workers. Each has a configurable deadline of 5 to 90 minutes. Set the two approved IDs before starting their jobs.

```bash
export FLIGHT_AWS_APPROVED=1
export FLIGHT_AWS_APPROVED_RUN_IDS='approved-first-id,approved-second-id'
export FLIGHT_AWS_TIMEOUT_MINUTES=70
deploy/aws/lakehouse.sh "$FLIGHT_AWS_REGION" "$FLIGHT_LAKEHOUSE_STACK" create
```

To plan a baseline, add the requested reporting range. The plan prints changed and unchanged months and hashes the staged source set. A manual worker run uses an approved ID consistently through all steps.

```bash
RUN_ID='approved-first-id'
AWS_RESULTS="$PWD/output/$RUN_ID"
mkdir -p output
deploy/aws/batch.sh "$FLIGHT_AWS_REGION" "$FLIGHT_LAKEHOUSE_STACK" "$RUN_ID" plan 2026-01:2026-08
deploy/aws/batch.sh "$FLIGHT_AWS_REGION" "$FLIGHT_LAKEHOUSE_STACK" "$RUN_ID" stage 2026-01:2026-08
deploy/aws/batch.sh "$FLIGHT_AWS_REGION" "$FLIGHT_LAKEHOUSE_STACK" "$RUN_ID" start
deploy/aws/batch.sh "$FLIGHT_AWS_REGION" "$FLIGHT_LAKEHOUSE_STACK" "$RUN_ID" wait
deploy/aws/batch.sh "$FLIGHT_AWS_REGION" "$FLIGHT_LAKEHOUSE_STACK" "$RUN_ID" fetch "$AWS_RESULTS"
deploy/aws/batch.sh "$FLIGHT_AWS_REGION" "$FLIGHT_LAKEHOUSE_STACK" "$RUN_ID" cleanup
```

Airflow automates the same stages in `aws` mode and runs cleanup after failure. Trigger a baseline with `{"through_month":8}` and a second run with `{"through_month":9}` when the September simulation is approved. The second plan should identify only September. Airflow uses `refresh-` plus the first 24 characters of the candidate hash as the default ID. To authorize a retry after a failed launch, use a short explicit `retry_suffix`, then add the resulting ID to the approved list.

For an approved future scheduled run, set `FLIGHT_AWS_SCHEDULED_PERIOD` to the expected month, for example `2026-10`, and include `refresh-2026-10` in the approved run IDs. Airflow uses that ID only when October is the sole affected month. Keep the scheduler running and its AWS CLI session authenticated. A cached CLI sign-in can expire before the next daily run.

## Verify and publish

A successful V2 batch archives the seven CSVs, the run report and a compressed log. Fetch verifies those checksums. The local release builder validates the core metrics and Route Explorer assets before Vercel publication.

```bash
.venv-v2/bin/python -m scripts.release_dashboard --source "$AWS_RESULTS" --origin 'AWS EC2' \
  --destination output/v2/cloud-candidate --require-route-explorer
.venv-v2/bin/python -m scripts.release_dashboard --check --destination output/v2/cloud-candidate --require-route-explorer
```

For scheduled publication, the local Airflow environment needs the project link in `frontend/.vercel/project.json`, `FLIGHT_VERCEL_URL` for its production domain, and access to the authenticated local Vercel CLI or a token supplied through the environment. Set `FLIGHT_VERCEL_APPROVED=1` only after approval. Airflow verifies that the linked account is on Hobby, creates a production candidate without assigning the existing domain, and promotes a ready build. [Vercel deployment options](https://vercel.com/docs/cli/deploy) · [Vercel promotion](https://vercel.com/docs/cli/promote)

If the Mac's Python installation reports a missing HTTPS CA store, set the trusted certificate bundle in the scheduler shell before starting Airflow. The BTS discovery and Vercel manifest checks use Python's HTTPS verification.

```bash
export SSL_CERT_FILE="$(.venv-v2/bin/python -m certifi)"
```

## Cleanup and storage retention

Check the worker stack is gone, the instance is terminated, and its root EBS volume and public IPv4 address are released. The worker uses a public IPv4 address for outgoing package downloads and has no inbound security group rules. It requests no Elastic IP, NAT gateway or load balancer. The persistent bucket remains available after worker cleanup.

The retained bucket uses S3 Standard, versioning and server-side encryption. Lifecycle expiry applies to temporary staging objects, with incomplete multipart uploads aborted separately. Raw sources, Delta history, run reports and validated releases stay outside auto-expiry.

Permanent removal is a separate approval. First export any data, history and run evidence that must be retained and confirm the exact lakehouse account, region and bucket. After explicit approval, disable termination protection on the persistent stack and delete that stack. The bucket is retained by CloudFormation. Then inspect and remove all required object versions and delete markers from that specific bucket before deleting it. An ordinary batch cleanup never performs those steps.

[Storage and cost summary](AWS_COSTS.md)
