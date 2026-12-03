"""Additive Route Explorer schemas shared by Spark, CSV and static releases."""

from src.contracts import CAUSE_COLUMNS, CAUSE_COUNT, FLIGHT_COLUMNS, GRAINS

ROUTE_GRAIN = GRAINS["route_hotspots"]
ROUTE_HOURS = "route_departure_hour"
ROUTE_CAUSES = "route_delay_reason"
CAUSE_MEASURES = (CAUSE_COUNT, *CAUSE_COLUMNS)
ROUTE_SCHEMAS = {
    ROUTE_HOURS: (*ROUTE_GRAIN, "departure_hour", *FLIGHT_COLUMNS),
    ROUTE_CAUSES: (*ROUTE_GRAIN, *CAUSE_MEASURES),
}
ROUTE_EXPLORER_TABLES = tuple(ROUTE_SCHEMAS)
