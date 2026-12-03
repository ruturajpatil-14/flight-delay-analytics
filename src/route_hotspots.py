"""Generate output/route_hotspots.csv from the published Silver Delta table."""

if __name__ == "__main__" and __package__ is None:
    import sys
    from pathlib import Path

    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.analytics.aggregates import flight_totals
from src.contracts import GRAINS

NAME = "route_hotspots"


def analyze(flights):
    # Origin and destination remain separate. Volume thresholds belong to the UI.
    return flights.groupBy(*GRAINS[NAME]).agg(*flight_totals())


if __name__ == "__main__":
    from src.processing import run_cli

    run_cli({NAME: analyze}, silver_only=True)
