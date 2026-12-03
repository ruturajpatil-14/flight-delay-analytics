"""Materialize and reconcile the five analytical Delta tables."""

from functools import reduce
from math import isclose
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F, types as T

from src.analytics.aggregates import (
    CAUSE_MEASURES, FLIGHT_STATUSES, TOTAL_CAUSE_MINUTES, cause_totals, count_when, flight_totals,
    reported_cause_minutes,
)
from src.contracts import (
    CAUSES, CAUSE_COLUMNS, CAUSE_COUNT, COUNT_COLUMNS, FLIGHT_COLUMNS, GRAINS, PERIOD_AIRLINE, SCHEMAS,
)

GOLD_SCHEMAS = {**SCHEMAS, "delay_reason": (*SCHEMAS["delay_reason"], TOTAL_CAUSE_MINUTES)}
ROLES = ("origin", "destination")
ANALYTICAL_COLUMNS = (
    *PERIOD_AIRLINE, "origin", "origin_city", "destination", "destination_city", "departure_hour",
    *FLIGHT_STATUSES, "ArrDelay", *(column for column, _, _ in CAUSES),
)
COUNT_MEASURES = {*COUNT_COLUMNS, CAUSE_COUNT}
DOUBLE_MEASURES = (set(FLIGHT_COLUMNS) | set(CAUSE_MEASURES)) - COUNT_MEASURES


def analytical_flights(silver):
    return silver.withColumnRenamed("Origin", "origin").select(*ANALYTICAL_COLUMNS)


def build_gold(spark: SparkSession, silver: DataFrame, gold_dir: Path | None, analyses: dict, *, write=None):
    # Silver preserves BTS's Origin field. Spark/Delta treat case-only names as
    # duplicates, so use the dashboard's exact lower-case spelling at the Gold boundary.
    flights = analytical_flights(silver)
    tables = {}
    for name, analyze in analyses.items():
        if name not in GOLD_SCHEMAS:
            raise ValueError(f"Unknown Gold analysis {name}.")
        table = analyze(flights)
        validate_schema(name, table)
        if write is not None:
            tables[name] = write(name, table)
        else:
            path = str(gold_dir / name)
            # Each aggregate fits in a single file for the V1 snapshot.
            table.coalesce(1).write.format("delta").mode("overwrite").save(path)
            tables[name] = spark.read.format("delta").load(path)
    validate_gold(flights, tables)
    return tables


def validate_schema(name, frame):
    if tuple(frame.columns) != GOLD_SCHEMAS[name]:
        raise ValueError(f"gold_{name} columns do not match its analytical schema: {', '.join(frame.columns)}.")
    for field in frame.schema.fields:
        column = field.name
        if column in ("Year", "Month", "departure_hour"):
            expected = T.IntegerType()
        elif column in COUNT_MEASURES:
            expected = T.LongType()
        elif column in DOUBLE_MEASURES:
            expected = T.DoubleType()
        else:
            expected = T.StringType()
        if field.dataType != expected:
            raise ValueError(
                f"gold_{name}.{column} has type {field.dataType.simpleString()}; "
                f"expected {expected.simpleString()}."
            )


def _invalid_number(column):
    return F.isnan(column) | (F.abs(column) == F.lit(float("inf")))


def _invalid_row(name):
    invalid = F.lit(False)
    for column in GRAINS[name]:
        invalid = invalid | F.col(column).isNull()

    if name == "delay_reason":
        for column in (*CAUSE_COLUMNS, TOTAL_CAUSE_MINUTES):
            minutes = F.col(column)
            invalid = invalid | F.coalesce(_invalid_number(minutes) | (minutes < 0), F.lit(False))
        reported = F.col(CAUSE_COUNT)
        return (
            invalid | reported.isNull() | (reported < 0)
            | ~F.col(TOTAL_CAUSE_MINUTES).eqNullSafe(reported_cause_minutes())
            | ((reported == 0) != F.col(TOTAL_CAUSE_MINUTES).isNull())
        )
    if name == "departure_hour":
        invalid = invalid | ~F.col("departure_hour").between(-1, 23)
    if name == "airport_hotspots":
        invalid = invalid | ~F.col("airport_role").isin(*ROLES)

    scheduled = F.col("scheduled_flights")
    completed = F.col("completed_flights")
    late = F.col("late_arrivals")
    severe = F.col("severe_arrivals")
    for column in COUNT_COLUMNS:
        count = F.col(column)
        invalid = invalid | count.isNull() | (count < 0) | (count > scheduled)
    for column in DOUBLE_MEASURES.intersection(FLIGHT_COLUMNS):
        minutes = F.col(column)
        invalid = invalid | minutes.isNull() | _invalid_number(minutes)
    return (
        invalid | (scheduled == 0) | (late > completed) | (severe > late)
        | (F.col("late_arrival_delay_minutes") < 15 * late)
    )


def _gold_rollup(name, frame):
    if name == "airport_hotspots":
        frame = frame.withColumn("_role", F.col("airport_role"))
    else:
        frame = frame.withColumn("_role", F.lit(""))
    measures = CAUSE_MEASURES if name == "delay_reason" else FLIGHT_COLUMNS
    return frame.groupBy(*PERIOD_AIRLINE, "_role").agg(
        *(F.sum(column).alias(column) for column in measures),
        F.count("*").alias("_rows"),
        F.count_distinct(F.struct(*GRAINS[name])).alias("_groups"),
        count_when(_invalid_row(name)).alias("_invalid"),
    ).withColumn("_table", F.lit(name))


def _period_key(row):
    return tuple(row[column] for column in PERIOD_AIRLINE)


def _same_measure(column, actual, expected):
    if actual is None or expected is None or column in COUNT_MEASURES:
        return actual == expected
    return isclose(actual, expected, rel_tol=1e-10, abs_tol=1e-8)


def validate_gold(silver, tables):
    """Collect only reporting-period/airline totals, never flight records."""
    if not tables:
        raise ValueError("No Gold tables were selected for validation.")
    expected_rollup = (
        silver.groupBy(*PERIOD_AIRLINE).agg(*flight_totals(), *cause_totals())
        .withColumn(TOTAL_CAUSE_MINUTES, reported_cause_minutes())
    )
    expected = {_period_key(row): row for row in expected_rollup.collect()}
    if not expected:
        raise ValueError("Silver contains no flights eligible for Gold aggregation.")

    rollups = []
    for name, frame in tables.items():
        validate_schema(name, frame)
        rollups.append(_gold_rollup(name, frame))
    actual_rollup = reduce(lambda left, right: left.unionByName(right, allowMissingColumns=True), rollups)

    expected_groups = {
        (name, role, key)
        for name in tables
        for role in (ROLES if name == "airport_hotspots" else ("",))
        for key in expected
    }
    counts = dict.fromkeys(tables, 0)
    for observed in actual_rollup.collect():
        name = observed["_table"]
        role = observed["_role"]
        key = _period_key(observed)
        group = (name, role, key)
        label = f"gold_{name}" + (f" ({role})" if role else "")
        if observed["_invalid"] or observed["_rows"] != observed["_groups"]:
            raise ValueError(f"{label} contains invalid or duplicate aggregate rows for {key}.")
        if group not in expected_groups:
            raise ValueError(f"{label} has an unexpected reporting group {key}.")
        expected_groups.remove(group)
        counts[name] += observed["_rows"]
        measures = CAUSE_MEASURES if name == "delay_reason" else FLIGHT_COLUMNS
        for column in measures:
            if not _same_measure(column, observed[column], expected[key][column]):
                raise ValueError(
                    f"{label} does not reconcile with Silver for {key}: "
                    f"{column} is {observed[column]}, expected {expected[key][column]}."
                )

    if expected_groups:
        name, role, key = sorted(expected_groups)[0]
        suffix = f" ({role})" if role else ""
        raise ValueError(f"gold_{name}{suffix} is missing reporting group {key}.")
    for name, count in counts.items():
        print(f"Gold gold_{name}: {count:,} rows reconciled with Silver.")
