"""Run the local Bronze, Silver, Gold, and dashboard export pipeline."""

from src import Airline_delay, airport_hotspots, delay_reason, departure_hour, route_hotspots
from src.processing import run_cli

ANALYSES = {
    module.NAME: module.analyze
    for module in (Airline_delay, delay_reason, departure_hour, airport_hotspots, route_hotspots)
}

if __name__ == "__main__":
    run_cli(ANALYSES)
