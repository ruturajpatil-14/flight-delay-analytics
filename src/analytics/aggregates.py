"""Additive flight and delay-cause measures shared by the Gold tables."""

from functools import reduce
from operator import add

from pyspark.sql import functions as F

from src.contracts import CAUSES, CAUSE_COLUMNS, CAUSE_COUNT, COUNT_COLUMNS, MINUTE_COLUMNS

FLIGHT_STATUSES = ("is_completed", "is_cancelled", "is_diverted", "is_late_arrival", "is_severe_delay")
TOTAL_CAUSE_MINUTES = "total_reported_cause_minutes"
CAUSE_MEASURES = (CAUSE_COUNT, *CAUSE_COLUMNS, TOTAL_CAUSE_MINUTES)


def count_when(condition):
    return F.count(F.when(condition, 1))


def flight_totals():
    # Rates can be recomputed from summed totals at any supported filter grain.
    arrival_minutes = F.col("ArrDelay").cast("double")
    return [
        F.count("*").alias(COUNT_COLUMNS[0]),
        *(count_when(F.col(status)).alias(name) for status, name in zip(FLIGHT_STATUSES, COUNT_COLUMNS[1:])),
        F.sum(F.when(F.col("is_completed"), arrival_minutes).otherwise(0.0)).alias(MINUTE_COLUMNS[0]),
        F.sum(F.when(F.col("is_late_arrival"), arrival_minutes).otherwise(0.0)).alias(MINUTE_COLUMNS[1]),
    ]


def cause_totals():
    # Preserve a null sum for an unreported cause and a zero for an explicit zero.
    any_reported = F.coalesce(*(F.col(source) for source, _, _ in CAUSES)).isNotNull()
    return [
        count_when(any_reported).alias(CAUSE_COUNT),
        *(F.sum(F.col(source).cast("double")).alias(exported) for source, exported, _ in CAUSES),
    ]


def reported_cause_minutes():
    minutes = [F.col(name) for name in CAUSE_COLUMNS]
    combined = reduce(add, (F.coalesce(minute, F.lit(0.0)) for minute in minutes))
    return F.when(F.coalesce(*minutes).isNotNull(), combined)
