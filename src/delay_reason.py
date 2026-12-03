"""Generate Gold and CSV delay-cause summaries from the published Silver Delta table."""

if __name__ == "__main__" and __package__ is None:
    import sys
    from pathlib import Path

    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.analytics.aggregates import TOTAL_CAUSE_MINUTES, cause_totals, reported_cause_minutes
from src.contracts import GRAINS

NAME = "delay_reason"


def analyze(flights):
    return (
        flights.groupBy(*GRAINS[NAME]).agg(*cause_totals())
        .withColumn(TOTAL_CAUSE_MINUTES, reported_cause_minutes())
    )


if __name__ == "__main__":
    from src.processing import run_cli

    run_cli({NAME: analyze}, silver_only=True)
