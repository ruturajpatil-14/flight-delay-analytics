import csv
import shutil
import tempfile
import unittest
from datetime import date
from pathlib import Path

from pandas.testing import assert_frame_equal

from dashboard.data import read_table, reconcile_tables
from dashboard.metrics import filter_rows, summarize
from run_pipeline import ANALYSES
from src.contracts import CAUSE_COUNT, GRAINS, SCHEMAS
from src.ingestion.build_bronze import REQUIRED
from src.processing import run


def write_month(path, month, samples, *, reverse_header=False):
    columns = sorted(REQUIRED)
    if reverse_header:
        columns.reverse()
    with path.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=columns)
        writer.writeheader()
        flight_date = date(2026, month, 3)
        for number, sample in enumerate(samples, start=1):
            writer.writerow({
                "Year": 2026, "Month": month, "Reporting_Airline": "AA",
                "FlightDate": flight_date.isoformat(), "DayOfWeek": flight_date.isoweekday(),
                "Flight_Number_Reporting_Airline": number, "Tail_Number": "N001AA",
                "Origin": "LAX", "OriginCityName": "Los Angeles, CA",
                "Dest": "JFK", "DestCityName": "New York, NY",
                "CRSDepTime": "0700", "Cancelled": "0.00", "Diverted": "0.00",
                "ArrDelay": -10, "ArrDel15": "0.00", **sample,
            })


class PipelineTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.raw = Path(temp.name) / "raw"
        self.output = Path(temp.name) / "output"
        self.raw.mkdir()

    def test_two_months_reconcile_and_rerun_replaces(self):
        first_file = self.raw / "august.csv"
        write_month(first_file, 8, [
            {"CRSDepTime": "2400"},
            {"CRSDepTime": "0000", "ArrDelay": 15, "ArrDel15": "1.00", "CarrierDelay": 15},
            {"CRSDepTime": "1265", "ArrDelay": 60, "ArrDel15": 1, "WeatherDelay": 60},
            {"Cancelled": 1, "ArrDelay": 100, "ArrDel15": 1},
            {"Diverted": 1, "ArrDelay": 105, "ArrDel15": 1},
            {"CRSDepTime": "", "ArrDelay": "", "ArrDel15": ""},
        ])
        write_month(self.raw / "september.csv", 9, [
            {"Reporting_Airline": "DL", "Origin": "JFK", "Dest": "LAX", "CRSDepTime": "0959",
             "OriginCityName": "New York, NY", "DestCityName": "Los Angeles, CA"},
        ], reverse_header=True)
        original = first_file.read_bytes()
        run(ANALYSES, self.raw, self.output)
        tables = {name: read_table(self.output / f"{name}.csv", name) for name in SCHEMAS}
        reconcile_tables(tables)
        self.assertEqual({p.name for p in self.output.iterdir()}, {f"{name}.csv" for name in SCHEMAS})
        self.assertEqual(first_file.read_bytes(), original)
        for layer, table_name in (
            ("bronze", "flights"), ("bronze", "ingestion_log"), ("silver", "flights"),
            ("silver", "quarantine"), ("silver", "quality_report"), *(("gold", name) for name in SCHEMAS),
        ):
            self.assertTrue((self.raw.parent / layer / table_name / "_delta_log").is_dir())
        totals = summarize(tables["airline_delay"]).iloc[0]
        self.assertEqual(totals["scheduled_flights"], 7)
        self.assertEqual(totals["completed_flights"], 4)
        self.assertEqual(totals["late_arrivals"], 2)
        self.assertEqual(totals["severe_arrivals"], 1)
        self.assertEqual(totals["signed_arrival_delay_minutes"], 55)
        self.assertEqual(totals["late_arrival_delay_minutes"], 75)
        self.assertEqual(totals["late_arrival_rate"], 50)
        self.assertEqual(tables["delay_reason"][CAUSE_COUNT].sum(), 2)
        self.assertEqual(tables["delay_reason"]["weather_minutes"].sum(), 60)
        self.assertTrue(tables["delay_reason"]["security_minutes"].isna().all())

        hours = tables["departure_hour"].set_index("departure_hour")
        self.assertEqual(hours.loc[0, "scheduled_flights"], 2)
        self.assertEqual(hours.loc[-1, "scheduled_flights"], 2)
        self.assertEqual(hours.loc[9, "scheduled_flights"], 1)
        self.assertEqual(set(map(tuple, tables["route_hotspots"][["origin", "destination"]].to_numpy())),
                         {("LAX", "JFK"), ("JFK", "LAX")})
        self.assertEqual(filter_rows(tables["route_hotspots"], ["2026-09"], ["DL"])["scheduled_flights"].sum(), 1)

        run(ANALYSES, self.raw, self.output)
        for name, frame in tables.items():
            grain = list(GRAINS[name])
            actual = read_table(self.output / f"{name}.csv", name)
            assert_frame_equal(
                actual.sort_values(grain, ignore_index=True), frame.sort_values(grain, ignore_index=True),
            )

        shutil.copyfile(first_file, self.raw / "duplicate.csv")
        snapshot = {path.name: path.read_bytes() for path in self.output.glob("*.csv")}
        with self.assertRaisesRegex(ValueError, r"2026-08"):
            run(ANALYSES, self.raw, self.output)
        self.assertEqual({path.name: path.read_bytes() for path in self.output.glob("*.csv")}, snapshot)
        run({"airline_delay": ANALYSES["airline_delay"]}, self.raw, self.output, silver_only=True)
        self.assertEqual(read_table(self.output / "airline_delay.csv", "airline_delay")["scheduled_flights"].sum(), 7)

    def test_rejects_missing_input_and_schema(self):
        with self.assertRaisesRegex(ValueError, "No BTS CSV files"):
            run(ANALYSES, self.raw, self.output)
        (self.raw / "bad.csv").write_text("Year,Month\n2026,9\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "missing required columns"):
            run(ANALYSES, self.raw, self.output)

    def test_does_not_export_when_no_flights_can_pass_silver(self):
        write_month(self.raw / "bad.csv", 9, [{"Cancelled": "bad"}])
        with self.assertRaises(ValueError):
            run(ANALYSES, self.raw, self.output)
        self.assertFalse(self.output.exists())
        self.assertTrue((self.raw.parent / "silver" / "quarantine" / "_delta_log").is_dir())

    def test_rejects_malformed_raw_record(self):
        path = self.raw / "extra.csv"
        write_month(path, 9, [{}])
        with path.open(encoding="utf-8") as stream:
            header, row = list(csv.reader(stream))
        with path.open("w", newline="", encoding="utf-8") as stream:
            csv.writer(stream).writerows([header, [*row, "unexpected field"]])
        with self.assertRaisesRegex(ValueError, "extra.csv"):
            run(ANALYSES, self.raw, self.output, through="bronze")

    def test_rejects_malformed_output(self):
        self.output.mkdir()
        path = self.output / "airline_delay.csv"
        path.write_text("Year,Month\n2026,9\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "unexpected header"):
            read_table(path, "airline_delay")
        path.write_text(",".join(SCHEMAS["airline_delay"]) + "\n2026,9,AA,not-a-count\n", encoding="utf-8")
        with self.assertRaises(ValueError):
            read_table(path, "airline_delay")


if __name__ == "__main__":
    unittest.main()
