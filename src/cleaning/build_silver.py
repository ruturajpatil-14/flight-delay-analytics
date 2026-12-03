"""Type Bronze records and publish Silver flights, quarantines, and quality results."""

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F

from src.contracts import CAUSES, UNKNOWN_HOUR
from src.quality.checks import issue_array, quality_report

CAUSE_FIELDS = tuple(source for source, _, _ in CAUSES)
DIVERSION_STOPS = range(1, 6)
INTEGER_FIELDS = (
    "Year", "Quarter", "Month", "DayofMonth", "DayOfWeek", "Cancelled", "Diverted",
    "ArrDel15", "DepDel15", "DepartureDelayGroups", "ArrivalDelayGroups", "DistanceGroup",
    "DivAirportLandings", "DivReachedDest",
)
TIME_FIELDS = (
    "CRSDepTime", "DepTime", "WheelsOff", "WheelsOn", "CRSArrTime", "ArrTime", "FirstDepTime",
    *(f"Div{stop}Wheels{event}" for stop in DIVERSION_STOPS for event in ("On", "Off")),
)
NONNEGATIVE_FIELDS = (
    "ArrDelayMinutes", "DepDelayMinutes", "TaxiIn", "TaxiOut", "CRSElapsedTime",
    "ActualElapsedTime", "AirTime", "Flights", "Distance", "TotalAddGTime", "LongestAddGTime",
    "DivActualElapsedTime", "DivDistance",
    *(f"Div{stop}{kind}GTime" for stop in DIVERSION_STOPS for kind in ("Total", "Longest")),
)
DECIMAL_FIELDS = ("ArrDelay", "DepDelay", "DivArrDelay", *NONNEGATIVE_FIELDS, *CAUSE_FIELDS)
CODE_FIELDS = (
    "Reporting_Airline", "Origin", "Dest", "Tail_Number", "CancellationCode",
    *(f"Div{stop}{field}" for stop in DIVERSION_STOPS for field in ("Airport", "TailNum")),
)
ANALYTICAL_ALIASES = {
    "airline_code": "Reporting_Airline", "destination": "Dest",
    "origin_city": "OriginCityName", "destination_city": "DestCityName",
}
CLEAN_SOURCE = ("Flight_Number_Reporting_Airline", "OriginCityName", "DestCityName")
DUPLICATE_KEY = (
    "FlightDate", "Reporting_Airline", "Flight_Number_Reporting_Airline", "Origin", "Dest", "CRSDepTime",
)
NULL_FIELDS = (
    "FlightDate", "DayOfWeek", "Reporting_Airline", "Flight_Number_Reporting_Airline", "Tail_Number",
    "Origin", "Dest", "CRSDepTime", "Distance", "CRSElapsedTime", "ActualElapsedTime",
    "Cancelled", "Diverted", "ArrDelay", "DepDelay", "ArrDel15", "CancellationCode", *CAUSE_FIELDS,
)


def source_text(name, columns):
    if name not in columns:
        return F.lit(None).cast("string")
    value = F.trim(F.col(name))
    return F.when(value != "", value)


def integer_value(value):
    # The BTS flags can use spellings such as 0.00. Reject fractional inputs.
    return F.when(value.rlike(r"^[+-]?[0-9]+(\.0+)?$"), F.regexp_replace(value, r"\.0+$", "").try_cast("int"))


def decimal_value(value):
    number = value.try_cast("double")
    return F.when(F.abs(number) < F.lit(float("inf")), number)


def hhmm_value(value):
    integer = value.try_cast("int")
    return F.when(
        value.rlike(r"^[0-9]{1,4}$")
        & ((integer == 2400) | (integer.between(0, 2359) & (integer % 100 < 60))),
        integer,
    )


def outside(value, allowed):
    return ~F.coalesce(allowed(value), F.lit(False))


def any_issue(conditions):
    # greatest ignores nulls. Include false so a field with no applicable value yields false.
    return F.greatest(F.lit(False), *conditions)


def classify(bronze_df: DataFrame):
    columns = set(bronze_df.columns)
    text = {
        name: source_text(name, columns)
        for name in ("FlightDate", *INTEGER_FIELDS, *TIME_FIELDS, *DECIMAL_FIELDS, *CODE_FIELDS, *CLEAN_SOURCE)
    }
    parsed = {
        "FlightDate": F.when(text["FlightDate"].rlike(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$"), text["FlightDate"].try_cast("date")),
        **{name: integer_value(text[name]) for name in INTEGER_FIELDS},
        **{name: hhmm_value(text[name]) for name in TIME_FIELDS},
        **{name: decimal_value(text[name]) for name in DECIMAL_FIELDS},
        **{name: F.upper(text[name]) for name in CODE_FIELDS},
        **{name: text[name] for name in CLEAN_SOURCE},
    }
    date = parsed["FlightDate"]
    year = parsed["Year"]
    month = parsed["Month"]
    hour = parsed["CRSDepTime"]
    cancelled = parsed["Cancelled"]
    diverted = parsed["Diverted"]
    arr_delay = parsed["ArrDelay"]
    arr_del15 = parsed["ArrDel15"]
    completed = (cancelled == 0) & (diverted == 0) & arr_delay.isNotNull()
    late = completed & (arr_delay >= 15)
    severe = completed & (arr_delay >= 60)
    fly_return = F.coalesce(parsed["DivAirportLandings"] == 9, F.lit(False))

    date_period_mismatch = date.isNotNull() & (
        (F.year(date) != year)
        | (F.month(date) != month)
        | (parsed["DayofMonth"].isNotNull() & (F.dayofmonth(date) != parsed["DayofMonth"]))
    )
    invalid_status = outside(cancelled, lambda value: value.isin(0, 1)) | outside(
        diverted, lambda value: value.isin(0, 1),
    )
    invalid_arrival_flag = text["ArrDel15"].isNotNull() & outside(arr_del15, lambda value: value.isin(0, 1))
    invalid_arrival_delay = text["ArrDelay"].isNotNull() & arr_delay.isNull()
    invalid_cause_minutes = any_issue(
        text[name].isNotNull() & (parsed[name].isNull() | (parsed[name] < 0)) for name in CAUSE_FIELDS
    )
    # The date, reporting dimensions, identity, status and Gold inputs are required
    # for an analytically usable flight. Other issues leave the record reportable.
    rejected = {
        "invalid_flight_date": date.isNull(),
        "flight_date_period_mismatch": date_period_mismatch,
        "invalid_reporting_period": outside(year, lambda value: value.between(1900, 9999))
        | outside(month, lambda value: value.between(1, 12)),
        "source_reporting_period_mismatch": (year != F.col("source_year")) | (month != F.col("source_month")),
        "invalid_flight_identifiers": (
            outside(parsed["Reporting_Airline"], lambda value: value.rlike(r"^[A-Z0-9]{2,6}$"))
            | outside(parsed["Origin"], lambda value: value.rlike(r"^[A-Z0-9]{3}$"))
            | outside(parsed["Dest"], lambda value: value.rlike(r"^[A-Z0-9]{3}$"))
            | parsed["Flight_Number_Reporting_Airline"].isNull()
        ),
        "invalid_status_flags": invalid_status,
        "invalid_arrival_delay": invalid_arrival_delay,
        "invalid_arrdel15_flag": invalid_arrival_flag,
        "arrdel15_disagreement": completed & (arr_del15 != late.cast("int")),
        "invalid_cause_minutes": invalid_cause_minutes,
    }
    weekday = parsed["DayOfWeek"]
    crs_elapsed = parsed["CRSElapsedTime"]
    actual_elapsed = parsed["ActualElapsedTime"]
    dep_delay = parsed["DepDelay"]
    diverted_landed = (diverted == 1) & (parsed["DivReachedDest"] == 1)
    # Use elapsed durations and reported delays. Origin and destination clock
    # readings can differ by a time-zone offset, so do not subtract local HHMM.
    observed = {
        **rejected,
        "missing_essential_identifiers": any_issue(
            parsed[name].isNull() for name in ("Reporting_Airline", "Flight_Number_Reporting_Airline", "Origin", "Dest")
        ),
        "invalid_numeric_values": any_issue(
            text[name].isNotNull() & parsed[name].isNull() for name in (*INTEGER_FIELDS, *DECIMAL_FIELDS)
        ),
        "invalid_hhmm_values": any_issue(text[name].isNotNull() & parsed[name].isNull() for name in TIME_FIELDS),
        "invalid_scheduled_departure_time": text["CRSDepTime"].isNotNull() & hour.isNull(),
        "missing_scheduled_departure_time": text["CRSDepTime"].isNull(),
        "missing_or_invalid_weekday": outside(weekday, lambda value: value.between(1, 7)),
        "flight_date_weekday_mismatch": (F.weekday(date) + 1) != weekday,
        "missing_tail_number": parsed["Tail_Number"].isNull(),
        "missing_airport_city": parsed["OriginCityName"].isNull() | parsed["DestCityName"].isNull(),
        "missing_arrdelay_on_operated_flight": (cancelled == 0) & (diverted == 0) & text["ArrDelay"].isNull(),
        "missing_arrdel15_on_completed_flight": completed & text["ArrDel15"].isNull(),
        "negative_nonnegative_measure": any_issue(parsed[name] < 0 for name in NONNEGATIVE_FIELDS),
        "invalid_cancellation_code": text["CancellationCode"].isNotNull()
        & outside(parsed["CancellationCode"], lambda value: value.isin("A", "B", "C", "D")),
        "invalid_diversion_details": (
            text["DivAirportLandings"].isNotNull()
            & outside(parsed["DivAirportLandings"], lambda value: value.isin(0, 1, 2, 3, 4, 5, 9))
        ) | (
            text["DivReachedDest"].isNotNull() & outside(parsed["DivReachedDest"], lambda value: value.isin(0, 1))
        ),
        "fly_return_without_cancellation": fly_return & (cancelled == 0),
        "inconsistent_elapsed_delay": completed & (F.abs(actual_elapsed - crs_elapsed - (arr_delay - dep_delay)) > 1e-6),
        "inconsistent_elapsed_taxi_air": completed
        & (F.abs(actual_elapsed - parsed["TaxiOut"] - parsed["AirTime"] - parsed["TaxiIn"]) > 1e-6),
        "inconsistent_diversion_elapsed_delay": diverted_landed
        & (F.abs(parsed["DivActualElapsedTime"] - crs_elapsed - (parsed["DivArrDelay"] - dep_delay)) > 1e-6),
    }

    diagnostics = {
        "rejection_reasons": issue_array(rejected),
        "_record_issues": issue_array(observed),
        "departure_hour": F.when(hour == 2400, 0).otherwise(F.coalesce(F.floor(hour / 100).cast("int"), F.lit(UNKNOWN_HOUR))),
        "is_cancelled": cancelled == 1,
        "is_diverted": diverted == 1,
        "is_completed": completed,
        "is_late_arrival": late,
        "is_severe_delay": severe,
        "is_fly_return": fly_return,
        **{alias: parsed[source] for alias, source in ANALYTICAL_ALIASES.items()},
    }
    # Keep the original strings beside rejected records only so the quarantine is diagnosable.
    raw_record = F.when(F.size(diagnostics["rejection_reasons"]) > 0, F.struct(*bronze_df.columns))
    classified = bronze_df.withColumns({**parsed, **diagnostics, "_raw_record": raw_record})
    return classified, (*observed, "duplicate_candidate")


def detect_duplicates(classified: DataFrame) -> DataFrame:
    # Use the scheduled identity rather than the tail number, which may change.
    # A repeated identity is a review signal. Keep all matching flight records.
    keys = classified.where(
        (F.size("rejection_reasons") == 0) & F.col("CRSDepTime").isNotNull()
    ).groupBy(*DUPLICATE_KEY).count().where(F.col("count") > 1)
    candidates = keys.select(*DUPLICATE_KEY, F.lit(True).alias("_duplicate_key"))
    flagged = classified.join(candidates, list(DUPLICATE_KEY), "left").withColumn(
        "is_duplicate_candidate", F.coalesce(F.col("_duplicate_key"), F.lit(False)),
    )
    return flagged.withColumn(
        "quality_issues",
        F.concat(
            F.col("_record_issues"),
            F.array_compact(F.array(F.when(F.col("is_duplicate_candidate"), F.lit("duplicate_candidate")))),
        ),
    ).drop("_duplicate_key", "_record_issues")


def write_delta(frame: DataFrame, spark: SparkSession, path: Path, max_files: int) -> DataFrame:
    frame.coalesce(max_files).write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(str(path))
    return spark.read.format("delta").load(str(path))


def build_silver(spark: SparkSession, bronze_df: DataFrame, silver_dir: Path, run_id: str) -> DataFrame:
    def write(name, frame, max_files):
        return write_delta(frame, spark, silver_dir / name, max_files)

    return materialize_silver(bronze_df, run_id, write)


def materialize_silver(bronze_df, run_id, write):
    """Reuse the same classification and quality gates for snapshots and month writes."""
    classified, issue_names = classify(bronze_df)
    flights = detect_duplicates(classified)
    report = write("quality_report", quality_report(flights, issue_names, NULL_FIELDS, run_id), 1)
    summaries = report.collect()
    rejected_rows = sum(row["quarantined_rows"] for row in summaries)

    # Candidate review needs the accepted clean rows. Derived conditions alone
    # identify rejects, so the quarantine write does not need the duplicate join.
    rejected = classified.where(F.size("rejection_reasons") > 0) if rejected_rows else classified.limit(0)
    quarantine = write(
        "quarantine",
        rejected.select("_raw_record.*", "rejection_reasons", F.col("_record_issues").alias("quality_issues"),
                        F.lit(run_id).alias("quality_run_id")),
        2,
    )
    for row in sorted(summaries, key=lambda summary: (summary["source_year"], summary["source_month"])):
        print(
            f"Silver {row['source_file']} | {row['bronze_rows']:,} input | "
            f"{row['silver_rows']:,} accepted | {row['quarantined_rows']:,} quarantined | "
            f"{row['completed_flights']:,} completed | {row['cancelled_flights']:,} cancelled | "
            f"{row['diverted_flights']:,} diverted"
        )
        issues = ", ".join(f"{name}={row[name]:,}" for name in issue_names if row[name])
        if issues:
            print(f"Silver quality for {row['source_file']}: {issues}")

    empty_sources = [row["source_file"] for row in summaries if not row["silver_rows"]]
    if not summaries or empty_sources:
        sources = ", ".join(empty_sources) or "the Bronze snapshot"
        raise ValueError(f"Silver has no usable records for {sources}. Review the Silver quarantine table.")

    silver = write(
        "flights",
        flights.where(F.size("rejection_reasons") == 0).drop("_raw_record", "rejection_reasons"),
        8,
    )
    saved_silver, saved_quarantine = silver.count(), quarantine.count()
    if (
        saved_silver != sum(row["silver_rows"] for row in summaries)
        or saved_quarantine != rejected_rows
        or saved_silver + saved_quarantine != sum(row["bronze_rows"] for row in summaries)
    ):
        raise ValueError("Silver row counts do not reconcile with Bronze and the quarantine.")
    return silver
