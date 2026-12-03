"""Generate output/airport_hotspots.csv from the published Silver Delta table."""

if __name__ == "__main__" and __package__ is None:
    import sys
    from pathlib import Path

    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F

from src.analytics.aggregates import flight_totals
from src.contracts import GRAINS

NAME = "airport_hotspots"


def analyze(flights):
    # Each flight contributes once per role. The city is descriptive, so it is
    # selected within the airport group instead of splitting its flight counts.
    airports = flights.withColumn("airport", F.explode(F.array(
        F.struct(
            F.lit("origin").alias("airport_role"),
            F.col("origin").alias("airport_code"),
            F.col("origin_city").alias("city"),
        ),
        F.struct(
            F.lit("destination").alias("airport_role"),
            F.col("destination").alias("airport_code"),
            F.col("destination_city").alias("city"),
        ),
    ))).select("*", "airport.*")
    return airports.groupBy(*GRAINS[NAME]).agg(F.max("city").alias("city"), *flight_totals())


if __name__ == "__main__":
    from src.processing import run_cli

    run_cli({NAME: analyze}, silver_only=True)
