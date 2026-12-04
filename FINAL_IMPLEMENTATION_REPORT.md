# Flight Delay Analytics V2.0

## Implementation

The project keeps V1 at tag `v1.0` and V2 on `v2/incremental-lakehouse`. V2 adds a monthly Delta update path, an Airflow release workflow and a Route Explorer that loads data by origin. The live dashboard serves the verified V2 AWS release. [Private GitHub repository](https://github.com/ruturajpatil-14/flight-delay-analytics) · [Public dashboard](https://flight-delay-analytics-one.vercel.app/)

| Area | Main files | Reason for change |
| --- | --- | --- |
| Storage and incremental Spark | `src/storage.py`, `src/session.py`, `src/ingestion/plan.py`, `src/manifest.py`, `src/incremental.py`, `src/migration.py` | Support local Delta and S3A, replace only affected month partitions, remember source checksums and recover partial runs. |
| Persistent storage and EC2 | `deploy/aws/lakehouse.yaml`, `deploy/aws/template.yaml`, `deploy/aws/cloud_batch.py`, `deploy/aws/worker.sh` | Keep S3 independent of compute, enforce an approved run list and single writer, and terminate workers. |
| Scheduling and release | `orchestration/dags/bts_2026.py`, `orchestration/sources.py`, `orchestration/refresh.py`, `orchestration/publish.py` | Detect changes, validate local or cloud results, gate promotion and run cleanup after failures. |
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

The full Python suite passed **41 tests**. A later focused rerun passed **19 tests**, including the test for a preapproved scheduled month. The suite covers independent V1 September reconciliation, month replacement, an injected Gold failure and retry, core CSV and route-shard validation, cloud guards, and Airflow failure decisions. An actual Airflow 3.4 DAG dry run succeeded using isolated SQLite metadata. The AWS templates passed CloudFormation lint for Mumbai. Both GitHub Actions jobs passed for the V2 implementation. [GitHub checks](https://github.com/ruturajpatil-14/flight-delay-analytics/actions/runs/47182330703)

The January–September local migration read pinned V1 snapshots and processed the existing **5,298,998** records into the separate V2 layout in **141.827 seconds**. All five core dataset checksums match the published V1 manifest. The Route Explorer generated **359 origin shards** totaling **21,862,341 bytes**, with a largest shard of **993,761 bytes**. The migrated V2 Delta lakehouse and the new candidate assets are available under `data/lakehouse` and `output/v2/public-data` on the development Mac.

The local Delta tree measured **421,964,791 bytes** and the complete JSON bundle measured **28,257,608 bytes**. A clean Node 24 install, frontend unit tests, TypeScript check and Next.js production build passed. The browser check exercised LAX → JFK and JFK → LAX on real data, including carrier comparisons, monthly trends, hour detail and delay causes. The local Streamlit view passed the same route-detail smoke check. The S3A configuration loaded Hadoop **3.5.0**, the matching AWS connector and SDK bundle **2.35.4**, the instance-role provider and Delta's single-driver S3 LogStore in a local Spark session.

## Verified AWS execution

Airflow ran the approved jobs on December 4, 2026 IST using two sequential `m7i-flex.large` workers in Mumbai. Both runs used Spark 4.2.0, Delta Lake 4.4.1, and source commit `8d2556a`. The first September attempt lost its AWS connection during staging. AWS showed no stack, launch marker or writer lock for that attempt. Airflow retried with the same approved ID after connectivity returned.

| Approved job | Reporting months processed | Source records processed | Raw CSV bytes processed | Spark pipeline | Worker script |
| --- | --- | ---: | ---: | ---: | ---: |
| `refresh-ec3e656759c2f9a2e443df29` | January–August | 4,728,732 | 2,138,382,338 | 40 min 28 sec | 42 min 16 sec |
| `refresh-eec3fb866fb3cc4aaf06ab5d` | September | 570,266 | 258,296,398 | 6 min 59 sec | 8 min 30 sec |

The January–August release matched the corresponding V1 rows in all five core tables. The final January–September release covered **5,298,998 scheduled flights** and matched all five V1 table checksums. All **359 Route Explorer shards** matched the locally validated V2 hashes. A read-only audit compared the pinned Delta file references for all 11 analytical and operational data tables. January–August stayed intact. A local Spark time-travel check on copies of the two AWS airline Gold snapshots also matched the older rows in both directions.

A post-release Airflow run compared January–September against the live S3 manifest and skipped the processing and publication tasks because all nine source checksums were unchanged.

CloudFormation reported `DELETE_COMPLETE` for both worker stacks and all 11 resources in each stack. The EC2, root EBS and network interface checks confirmed cleanup. The temporary public IPv4 addresses were released, there were no project Elastic IPs and the S3 writer lock was absent. The termination-protected `flight-analytics-v2-lakehouse` stack retained the private, encrypted and versioned S3 Standard bucket. The bucket held **812,731,456 bytes** including retained versions and temporary staging. [Cost summary](docs/AWS_COSTS.md) · [Cloud runbook](docs/AWS_RUNBOOK.md)

The measured S3 footprint costs about **$0.02 per month** at the listed storage rate before credits, tax and request charges. The 88,570 bytes in temporary staging are covered by the staging-only lifecycle rule. The preflight budget was **$0.83** including a conservative tax allowance and first-month storage. The Free plan remained active. The AWS API reported an account-wide credit decrease of **$0.081371** between checks. [AWS resource and cost details](docs/AWS_COSTS.md)

## Public deployment

The verified V2 release `2026-01_2026-09-51b27f4bc74f` was promoted on December 4, 2026 at **08:23 IST** to the existing Vercel Hobby domain. The public manifest matched the AWS candidate after promotion. A browser check on the live site confirmed January–September coverage, the September batch details, and LAX → JFK and JFK → LAX Route Explorer views. The live site served these results after both EC2 stacks had been removed. [Public dashboard](https://flight-delay-analytics-one.vercel.app/) · [Vercel deployment](https://vercel.com/ruturajpatiltst-2250/flight-delay-analytics/3BLeUw1kbgX7JZJNX58KLxKdqB2y)

## Known limitations

Delta commits are atomic per table. The release pins a consistent set of versions. Future scheduled refreshes run while the Mac and Airflow are active and can reach AWS and BTS. Each new cloud run needs approval and a valid AWS CLI session. A worker can terminate at its deadline even if the Mac loses connectivity. CloudFormation cleanup still needs an authenticated client when connectivity returns. [Recovery instructions](docs/INCREMENTAL_RECOVERY.md) · [Architecture diagrams](docs/ARCHITECTURE.md)
