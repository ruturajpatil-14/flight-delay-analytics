# Data dictionary and metrics

The input is the BTS Reporting Carrier On-Time Performance monthly extract. One source record represents a reported scheduled flight. [BTS table and field definitions](https://transtats.bts.gov/TableInfo.asp?gnoyr_VQ=FGJ)

| Field or group | Meaning |
| --- | --- |
| `Year`, `Month`, `FlightDate` | The reporting period and flight date. Bronze and Silver partition by `source_year` and `source_month`. Gold partitions by `Year` and `Month`. |
| `Reporting_Airline` / `airline_code` | Reporting carrier code. |
| `Origin`, `Dest` | Airport codes. A route is the ordered origin and destination pair. |
| `OriginCityName`, `DestCityName` | City names where BTS reports them. |
| `CRSDepTime` | Scheduled local time at the origin. `2400` maps to midnight. Invalid or missing values use the unknown-hour category. |
| `Cancelled`, `Diverted` | BTS status flags. Preserve both even when they coexist. |
| `ArrDelay`, `ArrDel15` | Signed arrival-delay minutes and the BTS late flag checked by Silver. |
| `CarrierDelay`, `WeatherDelay`, `NASDelay`, `SecurityDelay`, `LateAircraftDelay` | Nullable reported cause minutes. Explicit zero contributes zero and missing values represent unavailable data. |
| `source_file`, `source_checksum`, `ingested_at`, `ingestion_run_id` | Original file, SHA-256 checksum, ingestion timestamp, and run that wrote the Bronze row. |
| `rejection_reasons`, `quality_issues` | Silver validation context. The quarantine retains the original rejected record. Possible duplicates are flagged for review. |

## Business metrics

| Metric | Calculation |
| --- | --- |
| Scheduled flights | Accepted Silver records. Quarantined records are accounted for separately. |
| Completed flights | Accepted flights with `Cancelled = 0`, `Diverted = 0` and a reported arrival delay. |
| Late arrival rate | Completed flights at least 15 minutes late divided by completed flights. |
| Severe delay rate | Completed flights at least 60 minutes late divided by completed flights. |
| Cancellation rate | Cancelled flights divided by scheduled flights. |
| Average signed arrival delay | Signed arrival-delay minutes divided by completed flights. Early arrivals reduce the average. |
| Reported cause share | Minutes for a cause divided by all reported cause minutes in the selection. |

Divide after summing the additive measures across filtered months and carriers. A zero denominator is shown as unavailable. Reporting coverage and observed flight volumes remain visible when using historical route rankings.

## Serving tables

| Gold table | Grain |
| --- | --- |
| `airline_delay` | Reporting month and airline |
| `delay_reason` | Reporting month and airline |
| `departure_hour` | Reporting month, airline and local departure hour |
| `airport_hotspots` | Reporting month, airline, airport and origin or destination role |
| `route_hotspots` | Reporting month, airline, origin and destination |
| `route_departure_hour` | Directional route grain and local departure hour |
| `route_delay_reason` | Directional route grain and nullable cause sums |

Core CSVs keep their V1 schema. Route Explorer sidecars supply the two extra analytical grains. The browser reads route detail by origin airport from checksummed JSON. [Metric definitions and validation](../README.md#metrics)
