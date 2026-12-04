# Flight Delay Analytics V2.0

An Automated Big Data Analytics Platform Using PySpark, Delta Lake and AWS

A PySpark Medallion pipeline and interactive dashboard for the C-DAC PGCP-BDA project. Analyze historical U.S. airline punctuality, cancellations, airport and route hotspots, and reported causes of delays. The public V1 release covers January–September 2026 and 5,298,998 scheduled flights in the BTS reporting-carrier dataset.

[Open the live Flight Delay Analytics dashboard](https://flight-delay-analytics-one.vercel.app/)

## Problem and objectives

Monthly BTS flight files arrive after the fact and may be revised. The project turns the raw records into consistent, filterable delay metrics and preserves source-level evidence for every release. V2 processes only new or revised reporting months after the initial baseline. It uses PySpark and Delta Lake for data processing, Apache Airflow for scheduling, CloudFormation for AWS resources, and Streamlit and Next.js for the dashboards.

The V2 release workflow builds candidates locally or on a temporary EC2 worker. Public promotion and AWS provisioning each have an approval gate.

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

## V2 monthly processing

Each reporting month is identified by its year, month and SHA-256 checksum. V2 filters Bronze, Silver and Gold computation to new, revised or interrupted months. It uses Delta `replaceWhere` on the target month partitions. Unchanged months keep their existing rows. The five public CSVs and two Route Explorer sidecars are assembled from the successful Delta versions across all reporting months.

The V1 data and its code are available through the `v1.0` tag and the existing data folders. For a fresh V2 checkout, install the same Python and Java dependencies described above. Use a separate environment on Mac if you have an older environment with broken links or native extensions.

```bash
python3.12 -m venv .venv-v2
.venv-v2/bin/python -m pip install -r requirements.txt
.venv-v2/bin/python run_pipeline.py --incremental --dry-run
.venv-v2/bin/python run_pipeline.py --incremental --result-file output/v2/run.json
.venv-v2/bin/python -m scripts.release_dashboard --source output/v2 --destination output/v2/public-data --require-route-explorer
```

For an existing validated V1 checkout, a one-time `--migrate-v1` run can build the V2 baseline from pinned V1 table versions and verify the original source checksums. [Migration and recovery](docs/INCREMENTAL_RECOVERY.md)

## Route Explorer

The Next.js dashboard has a dedicated directional Route Explorer. Choose origin, destination, reporting months and airlines. The view shows volume and the existing reliability metrics, comparable airline sample sizes, monthly trends, performance by scheduled local departure hour, and reported delay causes. Historical departure windows are descriptive. The release packages one detail file per origin and loads that file on selection. Streamlit can display the V2 route details using the same verified sidecars. [Data dictionary](docs/DATA_DICTIONARY.md)

```bash
FLIGHT_DASHBOARD_OUTPUT_DIR=output/v2 .venv-v2/bin/python -m streamlit run app.py
```

## Daily Airflow refresh

Airflow runs locally at **08:30 IST** while the Mac and scheduler are running. The `bts_2026` DAG checks the BTS archive, stages validated inputs, plans affected months, runs the incremental batch, verifies the release, and records the result. Its cleanup task also runs after processing or publication failures. [BTS archive](https://transtats.bts.gov/PREZIP/) · [Workflow and failure recovery](docs/INCREMENTAL_RECOVERY.md)

Start the Docker setup in dry-run mode or for local data processing.

```bash
docker compose up --build -d
FLIGHT_EXECUTION_MODE=local docker compose up -d
```

Open Airflow, unpause `bts_2026`, and trigger a test run. For the native scheduler, use a dedicated Airflow Python environment and the separate application environment for Spark.

```bash
python3.12 -m venv .venv-v2-airflow
.venv-v2-airflow/bin/python -m pip install "apache-airflow==3.4.0" \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.12.txt
export AIRFLOW_HOME="$PWD/.airflow-local-v2"
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:///$AIRFLOW_HOME/airflow.db"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/orchestration/dags" AIRFLOW__CORE__LOAD_EXAMPLES=false
export FLIGHT_ROOT="$PWD" FLIGHT_PYTHON="$PWD/.venv-v2/bin/python"
export FLIGHT_EXECUTION_MODE=dry-run
.venv-v2-airflow/bin/airflow standalone
```

[Open local Airflow](http://127.0.0.1:8080). The AWS and Vercel automation use the native scheduler's authenticated CLI environment. Follow the runbook to enable those modes after approval. [Cloud runbook](docs/AWS_RUNBOOK.md)

## AWS lakehouse and Vercel

CloudFormation defines an independent private S3 Standard bucket for validated source files, Delta tables and transaction logs, manifests, releases, and reports. A separate stack starts one time-limited EC2 worker. The writer lock serializes EC2 jobs and the worker uses its IAM role for S3. Cleanup removes the worker stack and retains the lakehouse.

The public site serves the January–September 2026 V2 release on Vercel Hobby. Airflow verifies the release and builds a Vercel candidate. A ready candidate can be promoted to the existing production domain after approval. The dashboard's **Snapshot processing** panel shows the latest Spark batch and the full reporting coverage. [Live dashboard](https://flight-delay-analytics-one.vercel.app/) · [Architecture diagrams](docs/ARCHITECTURE.md) · [AWS runbook](docs/AWS_RUNBOOK.md)

The V2 AWS baseline processed **4,728,732** January–August records in **40 min 28 sec** of Spark pipeline time. September added **570,266** records in **6 min 59 sec** and the combined release matched V1 across all five core tables. Both workers were removed. Private S3 holds the source data, Delta history, batch reports and verified exports. [Implementation report](FINAL_IMPLEMENTATION_REPORT.md) · [AWS cost summary](docs/AWS_COSTS.md)

## Known limitations and future scope

- Delta commits are atomic per table. Consumers use the successful-release manifest to read a consistent set of versions across the lakehouse.
- The BTS checker tracks 2026. For an existing local seed it establishes its first remote revision observation when the archive provides validators. Later header changes trigger a byte-level comparison. A manually supplied revised CSV can be planned directly when validators are unavailable.
- The Mac-hosted scheduler pauses when the machine or Airflow is off. The public site uses the last promoted static release while a batch is pending or fails verification.
- The current writer lock fits one EC2 worker at a time. Multi-writer ingestion, other reporting years and scheduled refresh beyond the account's Free plan would each require a separate design decision.

[Tests and benchmark evidence](FINAL_IMPLEMENTATION_REPORT.md)
