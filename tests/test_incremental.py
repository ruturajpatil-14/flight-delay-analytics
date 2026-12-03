"""Exercise incremental writes, publication recovery, and V1 parity using Delta."""

import csv
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from delta.tables import DeltaTable

from run_pipeline import ANALYSES
from scripts.release_dashboard import build_release, check_release
from src.contracts import SCHEMAS
from src.incremental import run_incremental
from src.manifest import read_state
from src.processing import run as run_full
from src.session import start_spark
from src.storage import Lakehouse, table_version
from tests.test_pipeline import write_month


def sorted_rows(path):
    with path.open(newline="", encoding="utf-8") as stream:
        reader = csv.reader(stream)
        return next(reader), sorted(reader)


class IncrementalDeltaTests(unittest.TestCase):
    def test_month_updates_failure_retry_and_full_snapshot_parity(self):
        with tempfile.TemporaryDirectory(prefix="flight-incremental-test-") as directory:
            root = Path(directory)
            raw = root / "raw"
            raw.mkdir()
            current = root / "incremental"
            route = current / "route_explorer"
            lakehouse = Lakehouse(root / "v2")
            september = raw / "september.csv"
            august = raw / "august.csv"
            write_month(august, 8, [{}, {"ArrDelay": 25, "ArrDel15": 1, "CarrierDelay": 25}])

            def process(**options):
                return run_incremental(ANALYSES, lakehouse, raw, current, route, **options)

            spark = start_spark()
            try:
                with patch("src.incremental.start_spark", return_value=spark), \
                     patch("src.processing.start_spark", return_value=spark), patch.object(spark, "stop"):
                    first = process(urls={"2026-08": "https://transtats.bts.gov/PREZIP/august.zip"})
                    self.assertEqual(first["changed_periods"], ["2026-08"])
                    self.assertEqual(first["records_processed"], 2)
                    self.assertEqual(first["processed_sources"][0]["source_url"],
                                     "https://transtats.bts.gov/PREZIP/august.zip")
                    bronze = DeltaTable.forPath(spark, lakehouse.table("bronze/flights"))
                    self.assertEqual(bronze.detail().first()["partitionColumns"], ["source_year", "source_month"])
                    saved_august = sorted_rows(current / "airline_delay.csv")[1]

                    write_month(september, 9, [
                        {"Reporting_Airline": "DL", "Origin": "JFK", "Dest": "LAX", "ArrDelay": 60,
                         "ArrDel15": 1, "WeatherDelay": 60},
                    ])
                    self.assertEqual(process(plan=True)["changed_periods"], ["2026-09"])
                    second = process()
                    self.assertEqual(second["changed_periods"], ["2026-09"])
                    self.assertEqual(second["records_processed"], 1)
                    self.assertEqual(sorted_rows(current / "airline_delay.csv")[1][:1], saved_august)
                    self.assertEqual(spark.read.format("delta").option("versionAsOf", first["table_versions"]["bronze/flights"])
                                     .load(lakehouse.table("bronze/flights")).count(), 2)
                    old_version = table_version(spark, lakehouse.table("bronze/flights"))
                    self.assertEqual(process()["status"], "UNCHANGED")
                    self.assertEqual(table_version(spark, lakehouse.table("bronze/flights")), old_version)

                    staged = {name: (current / f"{name}.csv").read_bytes() for name in SCHEMAS}
                    write_month(september, 9, [{"ArrDelay": 65, "ArrDel15": 1, "SecurityDelay": 65},
                                                {"Origin": "", "Cancelled": 1}])
                    with patch("src.incremental.build_gold", side_effect=RuntimeError("synthetic Gold failure")):
                        with self.assertRaisesRegex(RuntimeError, "synthetic Gold failure"):
                            process()
                    state = read_state(spark, lakehouse)
                    self.assertEqual(state["current"]["run_id"], second["run_id"])
                    self.assertEqual(state["pending_periods"], ["2026-09"])
                    self.assertEqual(staged, {name: (current / f"{name}.csv").read_bytes() for name in SCHEMAS})

                    recovered = process()
                    self.assertEqual(recovered["changed_periods"], ["2026-09"])
                    self.assertEqual(recovered["records_processed"], 2)
                    self.assertEqual(recovered["processed_sources"][1]["quarantined_rows"], 1)
                    self.assertEqual(read_state(spark, lakehouse)["pending_periods"], [])
                    self.assertEqual(bronze.toDF().count(), 4)
                    self.assertEqual(sorted_rows(current / "airline_delay.csv")[1][:1], saved_august)

                    full = root / "full"
                    run_full(ANALYSES, raw, full)
                    for name in SCHEMAS:
                        self.assertEqual(sorted_rows(full / f"{name}.csv"), sorted_rows(current / f"{name}.csv"), name)
                    release = root / "assets"
                    manifest = build_release(current, release, "Local Spark", require_route_explorer=True)
                    self.assertEqual(check_release(release, require_route_explorer=True), manifest)
                    self.assertEqual(set(manifest["periods"]), {"2026-08", "2026-09"})
            finally:
                spark.stop()


if __name__ == "__main__":
    unittest.main()
