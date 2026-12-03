# Flight Delay Analytics

A PySpark Medallion pipeline and interactive dashboard for the C-DAC PGCP-BDA project. Analyze historical U.S. airline punctuality, cancellations, airport and route hotspots, and reported causes of delays. The portfolio release covers January–September 2026 and 5,298,998 scheduled flights in the BTS reporting-carrier dataset.

[Open the live Flight Delay Analytics dashboard](https://flight-delay-analytics-one.vercel.app/)

## Source and architecture

The input is the monthly BTS **Reporting Carrier On-Time Performance (1987–present)** extract. The supplied September 2026 CSV has 570,266 records and 109 named BTS fields. Extract each monthly CSV into `data/raw/`. The pipeline reads the source files in place. [BTS data table and field definitions](https://transtats.bts.gov/TableInfo.asp?QO_fu146_anzr=b0-gvzr&V0s1_b0yB=D&gnoyr_VQ=FGJ)

```mermaid
flowchart TD
    RAW["BTS monthly CSVs · data/raw"] --> B["Bronze Delta · raw strings and source metadata"]
    B --> A["Bronze Delta · file checksum, count and ingestion status"]
    B --> S["Silver Delta · typed flights and eligibility flags"]
    S --> Q["Silver Delta · quarantine and file-level quality report"]
    S --> G["Five Gold Delta tables · airline, causes, hours, airports, routes"]
    G --> E["Five analytical CSVs · output"]
    E --> D["Streamlit and Plotly · six dashboard pages"]
```

Bronze makes the source reproducible. Silver establishes one set of validation rules and flight-status definitions. Gold answers specific analytical questions with additive counts and minute sums. The dashboard can open and filter the five small exports using Pandas.

Delta Lake stores compressed Parquet files with a transaction log. The log gives each table a version, records overwrite transactions, and supports reading a prior snapshot with `versionAsOf`. Bronze records the source manifest in its Delta commit metadata, so the pipeline can identify a table version even if a run was interrupted. [Delta Lake batch reads and writes](https://docs.delta.io/delta-batch/)

## Install and run

Verified on Apple Silicon with Python 3.12, Java 21, PySpark 4.2.0 and Delta Lake 4.4.1. The dependency pins pair Spark and Delta at supported versions. The PySpark session uses the distribution and Python interpreter from the active environment. On first use, Spark downloads the matching Delta JVM packages from Maven Central and caches them in `.spark-deps/`. [Delta Lake 4.4.1 release and Spark compatibility](https://github.com/delta-io/delta/releases/tag/v4.4.1)

```bash
cd ~/Desktop/flight-analytics
python3 -m venv .venv
source .venv/bin/activate
export JAVA_HOME="$(/usr/libexec/java_home -v 21)"
python3 -m pip install -r requirements.txt
python3 run_pipeline.py
streamlit run app.py
```

If the project already has `.venv`, activate it and run the installation command to update the pinned dependencies. Use `-v 17` in the Java command if JDK 17 is installed. Open [the local dashboard](http://127.0.0.1:8501).

## Process and inspect each layer

```bash
python3 run_pipeline.py --through bronze
python3 run_pipeline.py --through silver
python3 run_pipeline.py --through gold
python3 run_pipeline.py
```

Each `--through` command runs up to the selected phase. The last command also publishes the dashboard CSVs. A full run uses one Spark session, two worker threads, a 1.25 GiB JVM heap and eight shuffle partitions. The local Delta tables are unpartitioned. The pipeline uses Spark for flight records and collects only small validation summaries.

| Phase | Implementation | Delta path or serving output |
| --- | --- | --- |
| Bronze ingestion | `src/ingestion/build_bronze.py` | `bronze_flights` at `data/bronze/flights/` and `data/bronze/ingestion_log/` |
| Silver typing and quality | `src/cleaning/build_silver.py`, `src/quality/checks.py` | `silver_flights` at `data/silver/flights/`, plus `data/silver/quarantine/` and `data/silver/quality_report/` |
| Gold aggregation and validation | Five existing scripts in `src/`, `src/analytics/gold.py` | Five tables in `data/gold/` |
| CSV export | `src/export/export_gold.py` | Five analytical CSVs in `output/` |
| Visualization | `app.py`, `dashboard/` | Six Streamlit pages |

Inspect a Delta table from the project directory:

```python
from src.session import start_spark

spark = start_spark()
try:
    spark.read.format("delta").load("data/silver/quality_report").show(vertical=True)
finally:
    spark.stop()
```

### Bronze ingestion

Bronze uses a streaming preflight to check CSV structure, count source records and compute SHA-256 from the file bytes. PySpark ingests every named column as a string, preserving whitespace, signed values and leading zeroes. It drops the unnamed terminal CSV field only after confirming the field is empty. Bronze preserves cancellations, diversions and repeated source records.

Each row carries `source_file`, `source_year`, `source_month`, `source_checksum`, `ingested_at` and `ingestion_run_id`. The ingestion log adds the input row count, status, validation detail and Delta version. A matching file manifest reuses the current Bronze version. A changed source set replaces the current Bronze snapshot. Gold and Silver use overwrite transactions to regenerate their current tables.

### Silver quality

Silver types dates, status flags, delays, distances, elapsed times and HHMM clock fields. It standardizes source codes and keeps cancellation and diversion details. It retains negative signed delays and missing cause minutes. BTS code `2400` maps to departure hour 0. Missing or invalid departure times map to the unknown hour `-1` and remain eligible for the other aggregations.

Rows with unusable reporting periods, dates, required identifiers, status flags or analytical measures go to quarantine with original values and explicit reasons. The per-source quality report reconciles Bronze rows to accepted plus quarantined rows. It includes null percentages, optional-field warnings and elapsed-time checks. Elapsed-time comparisons use reported durations, delays and taxi/air times because the departure and arrival clocks can be in different local time zones.

The possible duplicate key uses flight date, reporting airline, flight number, origin, destination and scheduled departure time. Silver flags matches and retains the records for review. Tail number can change and is tracked separately. `DivAirportLandings=9` is flagged as a fly return. Silver preserves the BTS cancellation and diversion flags and reports code-9 records whose cancellation flag is zero. [BTS 2026 reporting directive](https://www.bts.gov/explore-topics-and-geography/modes/aviation/number-40-technical-directive-reporting-time)

### Gold analytics and dashboard export

The five Gold datasets are named `gold_airline_delay`, `gold_delay_reason`, `gold_departure_hour`, `gold_airport_hotspots` and `gold_route_hotspots`. Each uses year, month and reporting airline plus the dimensions listed below. Each script can run independently after Silver exists. It reads the latest Silver flights and replaces only its corresponding Gold table and export. Use the full pipeline after changing any source month so all five dashboard views use the same data.

| Script | Gold path in `data/gold/` | File in `output/` | Additional dimensions |
| --- | --- | --- | --- |
| `src/Airline_delay.py` | `airline_delay/` | `airline_delay.csv` | One row per month and airline |
| `src/delay_reason.py` | `delay_reason/` | `delay_reason.csv` | Five cause-minute sums and count of reporting records. Gold includes total reported cause minutes |
| `src/departure_hour.py` | `departure_hour/` | `departure_hour.csv` | Scheduled departure hour in the origin airport’s local time |
| `src/airport_hotspots.py` | `airport_hotspots/` | `airport_hotspots.csv` | Airport code and separate origin/destination roles |
| `src/route_hotspots.py` | `route_hotspots/` | `route_hotspots.csv` | Directional origin and destination, including small routes |

The four performance tables carry scheduled, completed, cancelled, diverted, late and severe counts plus signed and late-only delay-minute sums. For example, to combine two airline groups, sum their late arrivals and completed flights before dividing. Gold checks per-airline, per-month rollups against Silver, including separate reconciliation for origin and destination airport totals. Once the checks pass, the export component reads the persisted Gold tables, stages the CSVs and publishes them together under the dashboard’s file lock. A failed validation leaves the prior dashboard files available.

## Metrics

| Metric | Definition |
| --- | --- |
| Scheduled flights | All accepted Silver flight records in the selection. Bronze and the quality report account for quarantined source rows |
| Completed flights | `Cancelled = 0`, `Diverted = 0`, and `ArrDelay` present |
| Late arrival rate | Completed flights with `ArrDelay ≥ 15` divided by completed flights |
| Severe delay rate | Completed flights with `ArrDelay ≥ 60` divided by completed flights |
| Cancellation rate | `Cancelled = 1` divided by scheduled flights |
| Diversion rate | `Diverted = 1` divided by scheduled flights |
| Average signed arrival delay | Sum of completed flights’ `ArrDelay` divided by completed flights. Early arrivals contribute negative minutes |
| Average delay among late arrivals | Sum of arrival delay minutes for flights at least 15 minutes late divided by those late arrivals |
| Delay-cause share | Minutes attributed to one cause divided by all reported cause minutes in the selection |

Rates and shares are displayed as percentages. A zero denominator is shown as N/A. Silver compares completed flights’ `ArrDel15` with the calculated late flag and reports missing flags. Empty cause fields indicate no reported value. A cause with no recorded values is shown as N/A. An explicitly reported zero contributes zero minutes.

## Explore the dashboard

- **Overview** shows four headline KPIs, scheduled and completed volumes, the hourly pattern, airport and route hotspots, and insights computed from the selection.
- **Departure Hour** uses `CRSDepTime` at the origin airport. It maps `2400` to midnight and shows invalid or missing times as Unknown in the table. Hourly high and low markers use the selected minimum sample size.
- **Airport Hotspots** separates outbound flights that arrived late from inbound flights that arrived late. Each flight contributes once to each airport role. The volume scatter plot uses a logarithmic axis.
- **Route Hotspots** treats LAX → JFK and JFK → LAX as separate routes. Rankings require a minimum volume and use late-arrival counts, which reflect traffic and lateness. The searchable comparison includes small routes.
- **Delay Reasons** shows each BTS category’s minutes and share, overall or per airline. Reported categories capture operational attribution. Weather-related disruption can appear later as late-aircraft or NAS minutes.
- **Airline Reliability** compares rates and sample sizes for reporting carriers. Route mix, schedules, weather and airport mix can affect the results. The comparisons are unadjusted. Carrier names are shown for the validated 2026 lookup. [BTS 2026 reporting directive](https://www.bts.gov/explore-topics-and-geography/modes/aviation/number-40-technical-directive-reporting-time)

The sidebar’s month and airline selections apply to every page. An empty filter selects all available values. Airport, route and hour controls operate on their respective summaries. These exports support separate airport, route and hour analyses. A route-by-hour analysis would require a summary grouped by both fields.

## Add more months

Place one complete CSV per reporting month in `data/raw/` and run `python3 run_pipeline.py`. The raw directory defines the active dataset. Keep the older monthly CSVs there to retain those periods in the dashboard. The pipeline rejects multiple source files for the same month and reports missing optional or new fields in the Bronze log. New periods appear automatically in the dashboard filters.

## Verify

```bash
python3 -m unittest tests.test_bronze tests.test_silver tests.test_gold -v
python3 -m unittest discover -v
```

The tests cover source parsing and reuse, typed flights and quarantine, weighted metrics, airport/route reconciliation, the five Gold-to-CSV schemas, and rollback during CSV publication. The September integration tests independently reconcile the source and metrics and exercise the Streamlit pages and filters. With the Delta layers present, they also verify Bronze source types and metadata, Silver counts, and the contents of the persisted Gold tables against their CSV exports.

## Known limitations

- The pipeline builds a batch snapshot. Adding or replacing a source file rebuilds the active Bronze dataset and downstream layers.
- Delta commits are atomic per table. A run interrupted after an intermediate commit can leave the lake tables at different versions until the next successful full run. The dashboard stays on its last validated CSV publication.
- Delta retains old versions and data files for time travel. Repeated writes and large date ranges increase disk use. Keeping or expiring history is a separate maintenance decision.
- Monthly extracts cover reporting carriers and their reported operations. Cross-airline comparisons reflect differences in route and schedule mix, and cause minutes reflect BTS reporting attribution.

## Portfolio deployment

The batch runs on a single temporary EC2 instance. CloudFormation provisions a private S3 bucket for compressed BTS files, and the instance runs the existing Bronze, Silver and Gold code on its own disk. The worker publishes five aggregate CSVs, a run record and a compressed log, then stops. The Next.js dashboard on Vercel serves a versioned copy of the aggregates. Date and airline filters, KPIs and charts update in the browser, so an AWS batch or account outage leaves the published release available.

The December 3, 2026 release processed 2.40 GB of BTS CSV data and 5,298,998 scheduled flights on an `m7i-flex.large` in Mumbai (`ap-south-1`). The PySpark pipeline took 40 minutes and 20 seconds. Silver quarantined zero rows, and all five public data files matched the checksums of the independently generated local baseline.

```mermaid
flowchart LR
    BTS["Monthly BTS files"] --> S3["Private S3 staging"]
    S3 --> EC2["Temporary EC2 · PySpark and Delta"]
    EC2 --> RESULT["Private S3 · validated Gold CSVs"]
    RESULT --> SNAPSHOT["Versioned aggregate snapshot"]
    SNAPSHOT --> VERCEL["Vercel · interactive Next.js dashboard"]
```

### Run a refresh on AWS

Use an authenticated AWS CLI v2 profile for an active Free account and a Region that offers the eligible EC2 worker. The runner checks eligibility before provisioning. Replace the Region and run identifier as appropriate. The public snapshot below uses the nine available reporting months. [AWS Free account plan](https://docs.aws.amazon.com/awsaccountbilling/latest/aboutv2/free-tier-plans.html)

```bash
export AWS_PROFILE=flight-analytics
export AWS_REGION=ap-south-1
STACK=flight-analytics-2026-jan-sep
RUN_ID=2026-jan-sep
deploy/aws/batch.sh "$AWS_REGION" "$STACK" preflight
deploy/aws/batch.sh "$AWS_REGION" "$STACK" create "$RUN_ID"
deploy/aws/batch.sh "$AWS_REGION" "$STACK" upload 2026-01:2026-09
deploy/aws/batch.sh "$AWS_REGION" "$STACK" start
deploy/aws/batch.sh "$AWS_REGION" "$STACK" status
```

After `status` reports success, fetch the release into a new directory and build the public snapshot from the verified Gold exports. Keep the run record and log with the private batch artifacts. The stack retains its staging bucket so you can recover those artifacts before cleanup.

```bash
RELEASE="${TMPDIR:-/tmp}/flight-analytics-$RUN_ID"
deploy/aws/batch.sh "$AWS_REGION" "$STACK" fetch "$RELEASE"
python3 -m scripts.release_dashboard --source "$RELEASE" --origin 'AWS EC2'
python3 -m scripts.release_dashboard --check
```

After verifying the local archive and snapshot, remove the resources created for this run.

```bash
deploy/aws/batch.sh "$AWS_REGION" "$STACK" cleanup "$RELEASE"
```

### Verify and publish the dashboard

For a local-data preview, run `python3 -m scripts.release_dashboard` from the project root to package the existing Gold exports with the `Local Spark` label. For either data source, verify the bundle and build with Node 22 or later.

```bash
python3 -m scripts.release_dashboard --check
cd frontend
npm ci
npm test
npm run build
```

Serve `frontend/out` locally to preview the production build. For Vercel, deploy `frontend` as the project root with Next.js and the default build command. The build includes only the five aggregate datasets and their manifest. Vercel requires no AWS credentials. The repository's dashboard workflow validates the release checksums, reconciles the aggregate tables, runs the KPI tests and builds the same dashboard. [Vercel Hobby plan](https://vercel.com/docs/plans/hobby)

This checkout's `frontend` folder is linked to the Hobby project `flight-delay-analytics`. After building and verifying a refresh, run `npx vercel@latest deploy --prod` from that folder to update the public dashboard.

## Daily Airflow sync for 2026

On this Mac you can run standalone Airflow with the existing application environment.
From the project directory, install Airflow once in a separate Python 3.12 environment:

```sh
python3.12 -m venv .venv-airflow
.venv-airflow/bin/python -m pip install "apache-airflow==3.4.0" --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.12.txt
```

Start the scheduler from the same directory. Use the application interpreter with
Spark installed for `FLIGHT_PYTHON`:

```sh
export FLIGHT_ROOT="$PWD" FLIGHT_PYTHON="$PWD/.venv-local/bin/python"
export AIRFLOW_HOME="$PWD/.airflow-local" AIRFLOW__CORE__DAGS_FOLDER="$PWD/orchestration/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=false
source .venv-airflow/bin/activate
airflow standalone
```

Alternatively, start the containerized scheduler with Docker Compose:

```sh
docker compose up --build -d
docker compose logs -f airflow
```

Open [Airflow](http://localhost:8080), sign in with the standalone credentials from
the startup logs, and unpause **bts_2026**. Choose **Trigger** to run immediately.
The service checks daily at **08:30 India time (03:00 UTC)** while the scheduler is running.
For the dashboard, start Streamlit from the same checkout with your application
environment, e.g. `.venv-local/bin/python -m streamlit run app.py`. An open dashboard
checks the five export files every 30 seconds and reloads when a publication changes.
Existing month and airline selections still apply.

The single Airflow task reads the [BTS reporting-carrier archive listing](https://transtats.bts.gov/PREZIP/)
and downloads the complete monthly ZIP for each missing 2026 release. It recognizes
both archive naming conventions and reuses existing CSVs, including September.
Each run checks January through December even if a late 2026 release arrives in 2027.
To start discovery at October, use
`BTS_START_MONTH=10 docker compose up -d`. Set it back to 1 and trigger once to
backfill earlier months. Previously acquired 2026 months remain in the analysis.

The synchronizer stages each download, checks the CSV member's ZIP CRC, validates
the Bronze schema and verifies every row's reporting month before publishing the
CSV under `data/raw/`. It runs the existing pipeline on a temporary folder of
hard links to the 2026 inputs. The raw files, Delta tables and exports live in
the shared checkout. The scheduler uses a separate Python environment from the
Java 21 and PySpark application runtime. The first image build downloads the
application dependencies, and Spark may download Delta jars on first use.

The task log lists pending months, downloaded files and Spark progress. An unlisted
month or an archive returning 404 stays pending. Network, validation and pipeline
errors fail the task and trigger up to two retries, 15 minutes apart. After fixing
a persistent error, clear the failed task or trigger a new run. The local manifest
at `data/.bts-2026.json` tracks acquired files and the last successfully exported
snapshot separately. A processing failure leaves the files available for retry.
The first run processes existing 2026 inputs once. An unchanged successful run
skips Spark. The DAG and file locks serialize runs on the same local filesystem.

Stop native standalone with Ctrl+C, or use `docker compose down` for the container. Airflow keeps its metadata and logs
in the named volume. The container needs write access to the shared project for
publishing data and locks. On Linux, match its user to your project owner if needed.
This deployment uses the official [Airflow standalone setup](https://airflow.apache.org/docs/apache-airflow/stable/start.html)
for a local machine.

For a manual sync from the application environment, run
`python sync_bts.py --start-month 1`. Run the offline acquisition tests with
`python -m unittest tests.test_sync_bts -v`.
