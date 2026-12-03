import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from pyspark.sql import functions as F

from src import airport_hotspots, delay_reason
from src.analytics.aggregates import TOTAL_CAUSE_MINUTES
from src.analytics.gold import validate_gold
from src.contracts import CAUSE_COUNT
from src.export.export_gold import export_gold
from src.session import start_spark


class GoldChecks(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = start_spark()
        cls.addClassCleanup(cls.spark.stop)

    def setUp(self):
        self.silver = self.spark.sql("""
            SELECT * FROM VALUES
                (2026, 9, 'AA', 'LAX', 'Los Angeles', 'JFK', 'New York',
                 true, false, false, true, false, 17.25D, 7.25D, 0D, NULL, NULL, 10D),
                (2026, 9, 'DL', 'JFK', 'New York', 'LAX', 'Los Angeles',
                 true, false, false, false, false, -8D, NULL, NULL, NULL, NULL, NULL)
            AS flights (Year, Month, airline_code, origin, origin_city, destination, destination_city,
                        is_completed, is_cancelled, is_diverted, is_late_arrival, is_severe_delay,
                        ArrDelay, CarrierDelay, WeatherDelay, NASDelay, SecurityDelay, LateAircraftDelay)
            """)

    def test_cause_total_retains_precision_and_nulls(self):
        causes = delay_reason.analyze(self.silver)
        rows = {row["airline_code"]: row for row in causes.collect()}
        self.assertEqual(rows["AA"][CAUSE_COUNT], 1)
        self.assertEqual(rows["AA"][TOTAL_CAUSE_MINUTES], 17.25)
        self.assertEqual(rows["AA"]["weather_minutes"], 0)
        self.assertIsNone(rows["AA"]["nas_minutes"])
        self.assertEqual(rows["DL"][CAUSE_COUNT], 0)
        self.assertIsNone(rows["DL"][TOTAL_CAUSE_MINUTES])
        validate_gold(self.silver, {"delay_reason": causes})

    def test_validator_detects_missing_airport_role(self):
        airports = airport_hotspots.analyze(self.silver).where(F.col("airport_role") == "origin")
        with self.assertRaisesRegex(ValueError, r"gold_airport_hotspots \(destination\) is missing"):
            validate_gold(self.silver, {"airport_hotspots": airports})


class ExportChecks(unittest.TestCase):
    def test_failed_csv_swap_rolls_back_previous_exports(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "output"
            root.mkdir()
            names = ("airline_delay", "delay_reason")
            for name in names:
                (root / f"{name}.csv").write_text(f"old {name}\n", encoding="utf-8")

            def fake_write(_frame, staging, name):
                (staging / f"{name}.csv").write_text(f"new {name}\n", encoding="utf-8")

            real_replace = Path.replace

            def fail_second_publication(path, target):
                if path.parent.parent == root and path.name == "delay_reason.csv":
                    raise OSError("simulated publication failure")
                return real_replace(path, target)

            with (
                patch("src.export.export_gold._write_csv", side_effect=fake_write),
                patch.object(Path, "replace", fail_second_publication),
                self.assertRaisesRegex(OSError, "simulated publication failure"),
            ):
                export_gold(dict.fromkeys(names), root)

            self.assertEqual({path.name for path in root.iterdir()}, {f"{name}.csv" for name in names})
            for name in names:
                self.assertEqual((root / f"{name}.csv").read_text(encoding="utf-8"), f"old {name}\n")


if __name__ == "__main__":
    unittest.main()
