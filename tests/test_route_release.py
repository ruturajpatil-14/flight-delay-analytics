"""Validate the compact route shards without requiring Spark or cloud access."""

import csv
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from dashboard.data import load_tables
from scripts.release_dashboard import aws_provenance, build_release, check_release
from src.contracts import SCHEMAS
from src.route_contracts import ROUTE_CAUSES, ROUTE_HOURS, ROUTE_SCHEMAS

PERIOD = (2026, 9, "AA")
EAST = (1, 1, 0, 0, 1, 0, 25, 25)
WEST = (1, 1, 0, 0, 0, 0, -2, 0)
TOTAL = tuple(a + b for a, b in zip(EAST, WEST))


def write_rows(path, columns, rows):
    with path.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.writer(stream)
        writer.writerow(columns)
        writer.writerows(rows)


class RouteReleaseTests(unittest.TestCase):
    def setUp(self):
        self.scratch = tempfile.TemporaryDirectory()
        self.addCleanup(self.scratch.cleanup)
        self.source = Path(self.scratch.name) / "output"
        self.source.mkdir()
        self.destination = Path(self.scratch.name) / "public" / "data"
        self.cause = (1, None, 25, None, 0, None)
        tables = {
            "airline_delay": [(*PERIOD, *TOTAL)],
            "delay_reason": [(*PERIOD, *self.cause)],
            "departure_hour": [(*PERIOD, 7, *EAST), (*PERIOD, 15, *WEST)],
            "route_hotspots": [(*PERIOD, "LAX", "JFK", *EAST), (*PERIOD, "JFK", "LAX", *WEST)],
            "airport_hotspots": [
                (*PERIOD, "origin", "LAX", "Los Angeles, CA", *EAST),
                (*PERIOD, "destination", "JFK", "New York, NY", *EAST),
                (*PERIOD, "origin", "JFK", "New York, NY", *WEST),
                (*PERIOD, "destination", "LAX", "Los Angeles, CA", *WEST),
            ],
        }
        for name, rows in tables.items():
            write_rows(self.source / f"{name}.csv", SCHEMAS[name], rows)

    def write_route_details(self, *, east=EAST, causes=None):
        directory = self.source / "route_explorer"
        directory.mkdir(exist_ok=True)
        write_rows(directory / f"{ROUTE_HOURS}.csv", ROUTE_SCHEMAS[ROUTE_HOURS], [
            (*PERIOD, "JFK", "LAX", 15, *WEST),
            (*PERIOD, "LAX", "JFK", 7, *east),
        ])
        write_rows(directory / f"{ROUTE_CAUSES}.csv", ROUTE_SCHEMAS[ROUTE_CAUSES], [
            (*PERIOD, "JFK", "LAX", 0, None, None, None, None, None),
            (*PERIOD, "LAX", "JFK", *(self.cause if causes is None else causes)),
        ])

    def test_v1_is_compatible_but_can_be_rejected_for_v2_publication(self):
        legacy = build_release(self.source, self.destination, "Local Spark")
        self.assertNotIn("routeExplorer", check_release(self.destination))
        self.assertEqual(set(legacy["tables"]), set(SCHEMAS))
        with self.assertRaisesRegex(ValueError, "Route Explorer"):
            check_release(self.destination, require_route_explorer=True)
        with self.assertRaisesRegex(ValueError, "Route Explorer"):
            build_release(self.source, self.destination, "Local Spark", require_route_explorer=True)

    def test_v2_shards_persist_direction_zeros_and_nulls(self):
        legacy = build_release(self.source, self.destination, "Local Spark")
        self.write_route_details()
        extension = build_release(self.source, self.destination, "Local Spark", require_route_explorer=True)
        self.assertNotEqual(legacy["releaseId"], extension["releaseId"])
        self.assertEqual(legacy["tables"], extension["tables"])
        self.assertEqual(extension, check_release(self.destination, require_route_explorer=True))
        self.assertEqual(sorted(extension["routeExplorer"]["origins"]), ["JFK", "LAX"])
        lax = json.loads((self.destination / "routes" / "LAX.json").read_bytes())
        self.assertEqual(lax["hours"], [[*PERIOD, "LAX", "JFK", 7, *EAST]])
        self.assertEqual(lax["causes"], [[*PERIOD, "LAX", "JFK", *self.cause]])
        local = load_tables(self.source)
        self.assertEqual(local[ROUTE_HOURS]["scheduled_flights"].sum(), 2)
        self.assertEqual(local[ROUTE_CAUSES]["flights_with_reported_causes"].sum(), 1)

    def test_aws_v2_receipt_separates_processed_months_from_snapshot_coverage(self):
        receipt = {
            "schema_version": 2, "environment": "aws-ec2", "periods": ["2026-08", "2026-09"],
            "input_files": [{"period": "2026-09", "bytes": 300}], "changed_periods": ["2026-09"],
            "processed_sources": [{"year": 2026, "month": 8, "bytes": 200, "bronze_rows": 2},
                                  {"year": 2026, "month": 9, "bytes": 300, "bronze_rows": 3}],
            "flight_counts_by_period": {"2026-08": {"scheduled_flights": 2}, "2026-09": {"scheduled_flights": 2}},
            "records_processed": 3, "aws_region": "ap-south-1", "worker_instance_type": "m7i-flex.large",
            "pipeline_seconds": 12.6, "runtime_versions": {"pyspark": "4.2.0", "delta-spark": "4.4.1"},
            "finished_at": "2026-12-04T00:00:00+00:00",
        }
        (self.source / "run.json").write_text(json.dumps(receipt), encoding="utf-8")
        tables = {"airline_delay": [(2026, 8, "AA", 2), (2026, 9, "AA", 2)]}
        with patch("scripts.release_dashboard.verify_aws_release"):
            execution, _ = aws_provenance(self.source, tables)
        self.assertEqual(execution["scheduledFlights"], 4)
        self.assertEqual(execution["pipelineSeconds"], 13)
        self.assertEqual(execution["rawBytes"], 500)
        self.assertEqual(execution["latestBatch"], {"periods": ["2026-09"], "records": 3, "rawBytes": 300})

    def test_bad_route_aggregates_do_not_replace_valid_manifest(self):
        self.write_route_details()
        valid = build_release(self.source, self.destination, "Local Spark", require_route_explorer=True)
        self.write_route_details(east=(*EAST[:-1], 99))
        with self.assertRaisesRegex(ValueError, "hour totals disagree"):
            build_release(self.source, self.destination, "Local Spark", require_route_explorer=True)
        self.assertEqual(valid, check_release(self.destination, require_route_explorer=True))
        self.write_route_details(causes=(1, None, 55, None, 0, None))
        with self.assertRaisesRegex(ValueError, "cause totals disagree"):
            build_release(self.source, self.destination, "Local Spark", require_route_explorer=True)

    def test_tampered_route_asset_is_rejected(self):
        self.write_route_details()
        build_release(self.source, self.destination, "Local Spark", require_route_explorer=True)
        file = self.destination / "routes" / "LAX.json"
        file.write_bytes(file.read_bytes() + b"\n")
        with self.assertRaisesRegex(ValueError, "does not match the manifest"):
            check_release(self.destination, require_route_explorer=True)
