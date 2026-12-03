"""Shared file and column definitions. Importing this module does not start Spark."""

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT / "data" / "raw"
OUTPUT_DIR = ROOT / "output"

PERIOD_AIRLINE = ("Year", "Month", "airline_code")
COUNT_COLUMNS = (
    "scheduled_flights",
    "completed_flights",
    "cancelled_flights",
    "diverted_flights",
    "late_arrivals",
    "severe_arrivals",
)
MINUTE_COLUMNS = ("signed_arrival_delay_minutes", "late_arrival_delay_minutes")
FLIGHT_COLUMNS = COUNT_COLUMNS + MINUTE_COLUMNS

# Keep the source columns, exported columns, and display labels together.
CAUSES = (
    ("LateAircraftDelay", "late_aircraft_minutes", "Late aircraft"),
    ("CarrierDelay", "carrier_minutes", "Carrier"),
    ("NASDelay", "nas_minutes", "NAS"),
    ("WeatherDelay", "weather_minutes", "Extreme weather"),
    ("SecurityDelay", "security_minutes", "Security"),
)
CAUSE_COLUMNS = tuple(exported for _, exported, _ in CAUSES)
CAUSE_COUNT = "flights_with_reported_causes"
UNKNOWN_HOUR = -1

GRAINS = {
    "airline_delay": PERIOD_AIRLINE,
    "delay_reason": PERIOD_AIRLINE,
    "departure_hour": (*PERIOD_AIRLINE, "departure_hour"),
    "airport_hotspots": (*PERIOD_AIRLINE, "airport_role", "airport_code"),
    "route_hotspots": (*PERIOD_AIRLINE, "origin", "destination"),
}
SCHEMAS = {
    name: grain + (
        (CAUSE_COUNT, *CAUSE_COLUMNS) if name == "delay_reason"
        else ("city", *FLIGHT_COLUMNS) if name == "airport_hotspots"
        else FLIGHT_COLUMNS
    )
    for name, grain in GRAINS.items()
}
