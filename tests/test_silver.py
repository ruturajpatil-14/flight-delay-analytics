"""Exercise Delta-backed Silver typing, quality counts, and preservation rules."""

import datetime
import tempfile
import unittest
from pathlib import Path

from pyspark.sql import types as T

from src.cleaning.build_silver import build_silver
from src.session import start_spark


class SilverTests(unittest.TestCase):
    def test_typing_status_flags_and_quarantine_reconcile(self):
        base = {
            "Year": "2026", "Month": "9", "DayOfWeek": "2", "FlightDate": "2026-09-01",
            "Reporting_Airline": "aa", "Flight_Number_Reporting_Airline": "0012", "Tail_Number": " n125aa ",
            "Origin": " lax ", "OriginCityName": "Los Angeles, CA", "Dest": "JFK", "DestCityName": "New York, NY",
            "CRSDepTime": "2400", "Cancelled": "0.00", "Diverted": "0.00", "ArrDelay": "-10",
            "ArrDel15": "0", "CarrierDelay": None, "CRSElapsedTime": "95.00", "ActualElapsedTime": "80.00",
            "DepDelay": "5.0", "TaxiIn": "10.00", "TaxiOut": "5.00", "AirTime": "65.00", "Distance": "200.5",
            "DivAirportLandings": None, "DivReachedDest": None,
            "source_file": "test.csv", "source_checksum": "sha256", "ingestion_run_id": "bronze-fixture",
        }
        changes = (
            {},
            {"ArrDelay": "15.00", "ArrDel15": "1.00", "CarrierDelay": "15", "Tail_Number": None, "DepDelay": "bad"},
            {"Flight_Number_Reporting_Airline": "0013", "CRSDepTime": "1265", "Cancelled": "1.00",
             "DivAirportLandings": "9", "ArrDelay": "100", "ArrDel15": "1"},
            {"Flight_Number_Reporting_Airline": "0014", "Diverted": "1.00", "DivReachedDest": "0.00",
             "DivAirportLandings": "1", "ArrDelay": "60", "ArrDel15": "1"},
            {"Flight_Number_Reporting_Airline": "0015", "FlightDate": "2026-09-31", "Cancelled": "1.5"},
            {"Flight_Number_Reporting_Airline": "0016", "ArrDelay": "60", "ArrDel15": "0"},
            {"Flight_Number_Reporting_Airline": "0017", "Month": "10", "FlightDate": "2026-10-01", "DayOfWeek": "4"},
        )
        spark = start_spark()
        self.addCleanup(spark.stop)
        schema = T.StructType(
            [T.StructField(name, T.StringType()) for name in base]
            + [T.StructField("source_year", T.IntegerType()), T.StructField("source_month", T.IntegerType())],
        )
        bronze = spark.createDataFrame(
            [{**base, **sample, "source_year": 2026, "source_month": 9} for sample in changes], schema,
        )
        with tempfile.TemporaryDirectory() as tmp:
            silver_dir = Path(tmp)
            silver = build_silver(spark, bronze, silver_dir, "silver-fixture")
            report, = spark.read.format("delta").load(str(silver_dir / "quality_report")).collect()
            self.assertEqual((report.bronze_rows, report.silver_rows, report.quarantined_rows), (7, 4, 3))
            self.assertEqual((report.completed_flights, report.cancelled_flights, report.diverted_flights), (2, 1, 1))
            self.assertEqual((report.late_arrivals, report.severe_arrivals, report.fly_return_records), (1, 0, 1))
            self.assertEqual((report.duplicate_candidate, report.invalid_status_flags, report.arrdel15_disagreement), (2, 1, 1))
            self.assertEqual(report.invalid_hhmm_values, 1)
            self.assertAlmostEqual(report.null_percentages["Tail_Number"], 100 / 7)

            rejected = spark.read.format("delta").load(str(silver_dir / "quarantine"))
            by_number = {row.Flight_Number_Reporting_Airline: row for row in rejected.collect()}
            self.assertEqual(by_number["0015"].FlightDate, "2026-09-31")
            self.assertIn("invalid_flight_date", by_number["0015"].rejection_reasons)
            self.assertIn("invalid_status_flags", by_number["0015"].rejection_reasons)
            self.assertEqual(by_number["0016"].rejection_reasons, ["arrdel15_disagreement"])
            self.assertEqual(by_number["0017"].rejection_reasons, ["source_reporting_period_mismatch"])

            self.assertIsInstance(silver.schema["FlightDate"].dataType, T.DateType)
            self.assertIsInstance(silver.schema["DayOfWeek"].dataType, T.IntegerType)
            self.assertIsInstance(silver.schema["CRSDepTime"].dataType, T.IntegerType)
            self.assertIsInstance(silver.schema["ArrDelay"].dataType, T.DoubleType)
            self.assertIsInstance(silver.schema["WeatherDelay"].dataType, T.DoubleType)
            results = {row.ArrDelay: row for row in silver.collect()}
            self.assertEqual(results[-10.0].FlightDate, datetime.date(2026, 9, 1))
            self.assertEqual(results[-10.0].departure_hour, 0)
            self.assertEqual(results[-10.0].Origin, "LAX")
            self.assertEqual(results[-10.0].Tail_Number, "N125AA")
            self.assertEqual(results[-10.0].Distance, 200.5)
            self.assertIsNone(results[-10.0].CarrierDelay)
            self.assertIsNone(results[15.0].DepDelay)
            self.assertIn("invalid_numeric_values", results[15.0].quality_issues)
            self.assertTrue(results[-10.0].is_duplicate_candidate and results[15.0].is_duplicate_candidate)
            self.assertTrue(results[15.0].is_late_arrival)
            self.assertTrue(results[100.0].is_cancelled and results[100.0].is_fly_return)
            self.assertFalse(results[100.0].is_completed or results[100.0].is_severe_delay)
            self.assertEqual(results[100.0].departure_hour, -1)
            self.assertTrue(results[60.0].is_diverted)
            self.assertFalse(results[60.0].is_completed or results[60.0].is_late_arrival)
