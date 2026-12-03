"""Build file-level Silver quality measures from one distributed aggregate."""

from pyspark.sql import DataFrame, functions as F

SOURCE_GROUP = ("source_file", "source_year", "source_month", "source_checksum")
STATUS_COUNTS = {
    "completed_flights": "is_completed",
    "cancelled_flights": "is_cancelled",
    "diverted_flights": "is_diverted",
    "late_arrivals": "is_late_arrival",
    "severe_arrivals": "is_severe_delay",
    "fly_return_records": "is_fly_return",
}


def count_where(condition):
    return F.count(F.when(condition, 1))


def issue_array(issues):
    return F.array_compact(F.array(*(F.when(condition, F.lit(name)) for name, condition in issues.items())))


def quality_report(flights: DataFrame, issue_names, null_fields, run_id: str) -> DataFrame:
    accepted = F.size("rejection_reasons") == 0
    by_file = flights.groupBy(*SOURCE_GROUP).agg(
        F.count("*").alias("bronze_rows"),
        count_where(accepted).alias("silver_rows"),
        count_where(~accepted).alias("quarantined_rows"),
        *(count_where(accepted & F.col(indicator)).alias(metric) for metric, indicator in STATUS_COUNTS.items()),
        *(count_where(F.array_contains("quality_issues", name)).alias(name) for name in issue_names),
        *(count_where(F.col(name).isNull()).alias(f"_null_{name}") for name in null_fields),
    )
    null_percentages = F.create_map(*(
        argument for name in null_fields
        for argument in (F.lit(name), 100.0 * F.col(f"_null_{name}") / F.col("bronze_rows"))
    ))
    return by_file.withColumns({
        "null_percentages": null_percentages,
        "quality_run_id": F.lit(run_id),
    }).drop(*(f"_null_{name}" for name in null_fields))
