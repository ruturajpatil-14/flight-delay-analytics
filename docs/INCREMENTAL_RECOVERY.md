# Monthly processing and recovery

## Plan and apply local changes

```bash
export FLIGHT_PYTHON="$PWD/.venv-v2/bin/python"
"$FLIGHT_PYTHON" run_pipeline.py --incremental --dry-run
"$FLIGHT_PYTHON" run_pipeline.py --incremental --result-file output/v2/run.json
```

Add a complete CSV to the relevant source directory and rerun. The source planner compares the reporting year, month and SHA-256. A changed historical file replaces its month partition. For a controlled exercise, pass `--period YYYY-MM` for each selected month. The usual run considers all recognized CSVs in the source directory.

The V2 ingestion ledger stores the source filename, official URL where available, byte size, checksum, Bronze and Silver row counts, quarantine count, processing timestamps and table versions. The local planning index is checked against its authoritative Delta ledger. A failed run records its pending months without advancing the successful-release pointer.

## Migrate the V1 baseline

The migration captures V1 table versions under its existing writer lock. It confirms the latest Bronze input checksums, reads the pinned table versions, and builds new partitioned tables in an independent lakehouse.

```bash
"$FLIGHT_PYTHON" run_pipeline.py --migrate-v1 --v1-root data --raw-dir data/raw \
  --lakehouse-root data/lakehouse --output-dir output/v2 --result-file output/v2/migration.json
"$FLIGHT_PYTHON" -m scripts.release_dashboard --source output/v2 \
  --destination output/v2/public-data --require-route-explorer
"$FLIGHT_PYTHON" -m scripts.release_dashboard --check \
  --destination output/v2/public-data --require-route-explorer
```

A migration requires a V2 destination without a successful release. Keep the original V1 Delta history and raw files in place while migrating. V1 continues to live at the `v1.0` tag. For the AWS demonstration, bootstrap January–August from their checked raw archives, then add September. This exercises the actual AWS ingestion and S3 transaction path.

## Recover a failed run

1. Read the failed Airflow task logs and the run's `summary.json`. AWS runs also preserve reports and a compressed worker log under the run ID where the worker reached its reporting step.
2. Keep the input files for every pending month. Resubmitting them replaces any partial writes to those month partitions. Readers that need a consistent view use the table versions in the last successful release.
3. Run cleanup for the failed EC2 stack. For a fresh approved launch of the same input snapshot, trigger the DAG with a distinct `retry_suffix` and approve the new printed run ID. A successful batch awaiting publication can be fetched again without launching EC2.
4. Verify the seven CSVs and the generated JSON before publishing. A failed verification leaves the public domain on the previously promoted release.

The first execution adopts validated local CSVs for months already on disk. Future BTS URL or validator changes trigger a fresh ZIP download and checksum comparison. Local files imported independently also go through checksum and schema validation. Managed revisions are stored separately under `data/.v2-refresh/sources/`.

## Airflow execution modes

| Mode | Result |
| --- | --- |
| `dry-run` | Reports available files and proposed local changes. |
| `local` | Updates the local V2 Delta lakehouse and packages a candidate in the local run's `dashboard-data` directory. |
| `aws` | Plans against the persistent AWS release pointer. A changed run needs an approved ID. A separate Vercel approval controls promotion. |

The default is dry run. Use a trigger configuration such as `{"through_month":8}` to simulate August coverage. The next run with `{"through_month":9}` can simulate September arrival. Set `FLIGHT_CHECK_BTS=0` to use existing local files for this exercise. After approval, configure the AWS region, stack and approved run IDs in the scheduler's environment. The 8:30 a.m. daily check remains active while the Mac and scheduler are running. [Cloud approval and publication runbook](AWS_RUNBOOK.md)
