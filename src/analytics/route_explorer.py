"""Add Gold grains needed for historical, directional route analysis."""

import csv
import tempfile
from pathlib import Path

from pyspark.sql import functions as F, types as T

from src.analytics.aggregates import cause_totals, count_when, flight_totals
from src.contracts import CAUSE_COUNT, COUNT_COLUMNS, FLIGHT_COLUMNS
from src.export.export_gold import _publish

from src.route_contracts import (
    CAUSE_MEASURES, ROUTE_CAUSES, ROUTE_EXPLORER_TABLES, ROUTE_GRAIN, ROUTE_HOURS, ROUTE_SCHEMAS,
)

def build_route_explorer(silver):
    flights = silver.withColumnRenamed("Origin", "origin")
    return {
        ROUTE_HOURS: flights.groupBy(*ROUTE_GRAIN, "departure_hour").agg(*flight_totals()),
        ROUTE_CAUSES: flights.groupBy(*ROUTE_GRAIN).agg(*cause_totals()),
    }


def _schema(name, table):
    columns = ROUTE_SCHEMAS[name]
    if set(columns) != set(table.columns) or len(columns) != len(table.columns):
        raise ValueError(f"{name} has an unexpected Gold schema.")
    for field in table.schema.fields:
        if field.name in {"Year", "Month", "departure_hour"}:
            expected = T.IntegerType()
        elif field.name in {*COUNT_COLUMNS, CAUSE_COUNT}:
            expected = T.LongType()
        elif field.name in ROUTE_GRAIN:
            expected = T.StringType()
        else:
            expected = T.DoubleType()
        if field.dataType != expected:
            raise ValueError(f"{name}.{field.name} must have type {expected.simpleString()}.")
    return table.select(*columns)


def _differences(actual, expected, measures, extra_checks):
    # Full joins catch missing and unexpected routes and compare null cause
    # minutes separately from explicitly reported zeros.
    reference = expected.withColumn("_present", F.lit(True)).alias("expected")
    comparison = actual.alias("actual").join(reference, list(ROUTE_GRAIN), "full")
    differs = F.col("actual._rows").isNull() | F.col("expected._present").isNull() | extra_checks
    for field in measures:
        left, right = F.col(f"actual.{field}"), F.col(f"expected.{field}")
        if field in {*COUNT_COLUMNS, CAUSE_COUNT}:
            differs |= ~left.eqNullSafe(right)
        else:
            tolerance = F.greatest(F.abs(left), F.abs(right)) * 1e-10 + F.lit(1e-8)
            close = (left.isNull() & right.isNull()) | F.coalesce(
                F.abs(left - right) <= tolerance, F.lit(False),
            )
            differs |= ~close
    return comparison.where(differs).select(*ROUTE_GRAIN)


def validate_route_explorer(silver, tables, routes=None):
    """Check each affected route against Silver and the existing route Gold grain."""
    if set(tables) != set(ROUTE_EXPLORER_TABLES):
        raise ValueError("Both Route Explorer Gold tables are required.")
    flights = silver.withColumnRenamed("Origin", "origin")
    if routes is None:
        routes = flights.groupBy(*ROUTE_GRAIN).agg(*flight_totals())

    hours = _schema(ROUTE_HOURS, tables[ROUTE_HOURS]).groupBy(*ROUTE_GRAIN).agg(
        *(F.sum(name).alias(name) for name in FLIGHT_COLUMNS),
        F.count("*").alias("_rows"),
        F.count_distinct("departure_hour").alias("_hours"),
        count_when(
            F.col("departure_hour").isNull() | ~F.col("departure_hour").between(-1, 23)
        ).alias("_invalid_hours"),
    )
    invalid_hours = (F.col("actual._rows") != F.col("actual._hours")) | (F.col("actual._invalid_hours") != 0)
    hours_errors = _differences(hours, routes, FLIGHT_COLUMNS, invalid_hours).withColumn("table", F.lit(ROUTE_HOURS))

    causes = _schema(ROUTE_CAUSES, tables[ROUTE_CAUSES]).groupBy(*ROUTE_GRAIN).agg(
        *(F.sum(name).alias(name) for name in CAUSE_MEASURES),
        F.count("*").alias("_rows"),
    )
    reference_causes = flights.groupBy(*ROUTE_GRAIN).agg(*cause_totals())
    cause_errors = _differences(
        causes, reference_causes, CAUSE_MEASURES, F.col("actual._rows") != 1,
    ).withColumn("table", F.lit(ROUTE_CAUSES))
    failure = hours_errors.unionByName(cause_errors).first()
    if failure is not None:
        raise ValueError(
            f"{failure['table']} disagrees with validated flight totals for "
            f"{failure['Year']}-{failure['Month']:02d} {failure['airline_code']} "
            f"{failure['origin']} → {failure['destination']}."
        )


def export_route_explorer(tables, directory):
    """Export all verified monthly slices as two deterministic aggregate sidecars."""
    if set(tables) != set(ROUTE_EXPLORER_TABLES):
        raise ValueError("Both Route Explorer Gold tables are required.")
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".route-export-", dir=directory) as tmp:
        staging = Path(tmp)
        order = ("origin", "destination", "Year", "Month", "airline_code")
        for name, table in tables.items():
            frame = _schema(name, table)
            fields = (*order, "departure_hour") if name == ROUTE_HOURS else order
            spark_dir = staging / name
            (
                frame.coalesce(1).sortWithinPartitions(*fields).write
                .option("header", True).option("escape", '"').csv(str(spark_dir))
            )
            part, = spark_dir.glob("part-*.csv")
            with part.open(encoding="utf-8", newline="") as stream:
                if tuple(next(csv.reader(stream, strict=True), ())) != ROUTE_SCHEMAS[name]:
                    raise ValueError(f"Staged {name}.csv does not match its release schema.")
            part.replace(staging / f"{name}.csv")
        _publish(staging, directory, tables)
