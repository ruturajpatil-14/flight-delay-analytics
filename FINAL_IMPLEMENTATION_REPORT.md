# Flight Delay Analytics V2.0

## Implementation

The project keeps V1 at tag `v1.0` and develops V2 on `v2/incremental-lakehouse`. V2 adds a monthly Delta update path, an Airflow release workflow, an origin-sharded Route Explorer and private GitHub history. The live dashboard serves the previous verified AWS release until V2 cloud verification and publication are approved. [Private GitHub repository](https://github.com/ruturajpatil-14/flight-delay-analytics) · [Public dashboard](https://flight-delay-analytics-one.vercel.app/)

| Area | Main files | Reason for change |
| --- | --- | --- |
| Storage and incremental Spark | `src/storage.py`, `src/session.py`, `src/ingestion/plan.py`, `src/manifest.py`, `src/incremental.py`, `src/migration.py` | Support local Delta and S3A, replace only affected month partitions, remember source checksums and recover partial runs. |
| Persistent storage and EC2 | `deploy/aws/lakehouse.yaml`, `deploy/aws/template.yaml`, `deploy/aws/cloud_batch.py`, `deploy/aws/worker.sh` | Keep S3 independent of compute, enforce an approved run list and single writer, and terminate workers. |
| Scheduling and release | `orchestration/dags/bts_2026.py`, `orchestration/sources.py`, `orchestration/refresh.py`, `orchestration/publish.py` | Detect changes, validate local or cloud results, gate promotion and guarantee a cleanup task. |
| Route Explorer | `src/analytics/route_explorer.py`, `src/route_contracts.py`, `scripts/release_dashboard.py`, `frontend/components/route-explorer.tsx`, `dashboard/views.py` | Reuse the existing directional aggregates, add route-hour and route-cause detail, and serve the details one origin at a time. |
| Verification and documentation | `tests/`, `.github/workflows/dashboard.yml`, `scripts/benchmark_incremental.py`, `docs/` | Check historical parity, failure recovery, release integrity, cost assumptions and reproducibility without AWS infrastructure in CI. |

## Measured benchmark

The benchmark used the complete local August and September 2026 CSVs on the same Mac. Both paths generated the same five core and two route analyses, then packaged the same hashed data content.

| Path | Raw records processed | Months processed | Time |
| --- | ---: | --- | ---: |
| Fresh two-month V2 build | 1,178,655 | August, September | 259.780 s |
| V2 update after the August baseline | 570,266 | September | 143.796 s |

The observed reduction was **44.65%** for this two-month benchmark. It is a local measurement, separate from the historical 40 min 20 sec V1 AWS run over 5,298,998 records. Reproduce it with `python -m scripts.benchmark_incremental 2026-08 2026-09`.

## Local verification

The full Python suite passed **41 tests**. A later focused rerun passed **19 tests**, including the test for a preapproved scheduled month. The suite covers independent V1 September reconciliation, month replacement, an injected Gold failure and retry, core CSV and route-shard validation, cloud guards, and Airflow failure decisions. An actual Airflow 3.4 DAG dry run succeeded using isolated SQLite metadata. The AWS templates passed CloudFormation lint for Mumbai.

The January–September local migration read pinned V1 snapshots and processed the existing **5,298,998** records into the separate V2 layout in **141.827 seconds**. All five core dataset checksums match the published V1 manifest. The Route Explorer generated **359 origin shards** totaling **21,862,341 bytes**, with a largest shard of **993,761 bytes**. The migrated V2 Delta lakehouse and the new candidate assets are available under `data/lakehouse` and `output/v2/public-data` on the development Mac.

The local Delta tree measured **421,964,791 bytes** and the complete JSON bundle measured **28,257,608 bytes**. A clean Node 24 install, frontend unit tests, TypeScript check and Next.js production build passed. The browser check exercised LAX → JFK and JFK → LAX on real data, including carrier comparisons, monthly trends, hour detail and delay causes. The local Streamlit view passed the same route-detail smoke check. The S3A configuration loaded Hadoop **3.5.0**, the matching AWS connector and SDK bundle **2.35.4**, the instance-role provider and Delta's single-driver S3 LogStore in a local Spark session. Actual S3 reads and writes remain part of the approved cloud test.

## AWS status and limitations

V2 created no AWS resources during local development. The previous V1 EC2 instance and its staging bucket were removed after the V1 batch. A private S3 lakehouse and up to two temporary EC2 jobs are planned for approved V2 verification. The estimate is **$0.83** including a conservative GST allowance and first-month S3 storage. An actual V2 S3 size, cost and verified productive runtime require the approved AWS runs. [Cost summary](docs/AWS_COSTS.md) · [Cloud runbook](docs/AWS_RUNBOOK.md)

Delta protects each table independently. The successful release pins a consistent selection of table versions. Cloud and Vercel activation have separate gates. The local scheduler only runs while the Mac and Airflow are active. [Recovery instructions](docs/INCREMENTAL_RECOVERY.md) · [Architecture diagrams](docs/ARCHITECTURE.md)
