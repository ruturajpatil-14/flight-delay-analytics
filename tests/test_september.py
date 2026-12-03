"""Reference checks for the supplied September 2026 download and its dashboard."""

import csv
import unittest
from collections import Counter, defaultdict

from streamlit.testing.v1 import AppTest

from dashboard.data import read_table, reconcile_tables
from dashboard.metrics import filter_rows, format_metric, summarize
from src.contracts import CAUSES, CAUSE_COUNT, FLIGHT_COLUMNS, OUTPUT_DIR, RAW_DIR, ROOT, SCHEMAS

PERIOD = "2026-09"
EXPECTED = {
    "scheduled_flights": 570266,
    "completed_flights": 563591,
    "cancelled_flights": 4864,
    "diverted_flights": 1811,
    "late_arrival_rate": 22.86,
    "severe_delay_rate": 8.15,
    "cancellation_rate": 0.85,
    "average_arrival_delay": 8.37,
}


class SeptemberTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        files = list(RAW_DIR.glob("*_2026_9.csv"))
        if not files:
            raise unittest.SkipTest("September 2026 reference download is absent.")
        cls.source = files[0]
        missing = [name for name in SCHEMAS if not (OUTPUT_DIR / f"{name}.csv").is_file()]
        if missing:
            raise unittest.SkipTest("Regenerate the analytical CSVs with python3 run_pipeline.py.")
        cls.tables = {name: read_table(OUTPUT_DIR / f"{name}.csv", name) for name in SCHEMAS}
        cls.september = {name: filter_rows(table, [PERIOD]) for name, table in cls.tables.items()}

    def test_september_totals_reconcile_with_independent_source_scan(self):
        reconcile_tables(self.tables)
        counts = Counter()
        airline_counts = defaultdict(Counter)
        cause_minutes = Counter()
        with self.source.open(newline="", encoding="utf-8-sig") as stream:
            for row in csv.DictReader(stream, strict=True):
                cancelled = float(row["Cancelled"]) == 1
                diverted = float(row["Diverted"]) == 1
                eligible = not cancelled and not diverted and bool(row["ArrDelay"])
                delay = float(row["ArrDelay"]) if eligible else 0
                late = eligible and delay >= 15
                severe = eligible and delay >= 60
                if eligible:
                    counts["arrdel15_errors"] += not row["ArrDel15"] or float(row["ArrDel15"]) != late
                airline_counts[row["Reporting_Airline"]].update(dict(zip(
                    FLIGHT_COLUMNS, (1, eligible, cancelled, diverted, late, severe, delay, delay if late else 0),
                )))
                counts[CAUSE_COUNT] += any(row[field] for field, _, _ in CAUSES)
                for field, column, _ in CAUSES:
                    if row[field]:
                        cause_minutes[column] += float(row[field])

        table = self.september["airline_delay"].set_index("airline_code")
        self.assertEqual(set(table.index), set(airline_counts))
        for code, expected in airline_counts.items():
            for column in FLIGHT_COLUMNS:
                self.assertEqual(table.loc[code, column], expected[column], (code, column))
        self.assertEqual(counts["arrdel15_errors"], 0)
        causes = self.september["delay_reason"]
        self.assertEqual(causes[CAUSE_COUNT].sum(), counts[CAUSE_COUNT])
        for column, value in cause_minutes.items():
            self.assertEqual(causes[column].sum(), value)

        actual = summarize(self.september["airline_delay"]).iloc[0]
        for metric, value in EXPECTED.items():
            self.assertAlmostEqual(actual[metric], value, places=2, msg=metric)

    def test_delta_layers_and_dashboard_exports(self):
        from pyspark.sql import functions as F, types as T

        from src.analytics.aggregates import TOTAL_CAUSE_MINUTES, reported_cause_minutes
        from src.ingestion.build_bronze import METADATA
        from src.session import start_spark

        data = RAW_DIR.parent
        bronze_path = data / "bronze" / "flights"
        silver_path = data / "silver" / "flights"
        if not all((path / "_delta_log").is_dir() for path in (bronze_path, silver_path)):
            self.skipTest("Build the Delta layers with python3 run_pipeline.py.")

        spark = start_spark()
        self.addCleanup(spark.stop)

        def delta(path):
            return spark.read.format("delta").load(str(path))

        def september(frame):
            return frame.where((F.col("source_year") == 2026) & (F.col("source_month") == 9))

        bronze = september(delta(bronze_path))
        with self.source.open(newline="", encoding="utf-8-sig") as stream:
            source_columns = {name for name in next(csv.reader(stream)) if name}
        for name in source_columns:
            self.assertEqual(bronze.schema[name].dataType, T.StringType(), name)
        audit_fields = [F.count(name).alias(name) for name in METADATA]
        metadata_counts = bronze.agg(F.count("*").alias("rows"), *audit_fields).first()
        self.assertEqual(metadata_counts["rows"], EXPECTED["scheduled_flights"])
        self.assertTrue(all(metadata_counts[name] == metadata_counts["rows"] for name in METADATA))

        ingested = september(delta(data / "bronze" / "ingestion_log")).where(F.col("status").isin("INGESTED", "REUSED"))
        self.assertTrue(ingested.where(
            (F.col("row_count") == EXPECTED["scheduled_flights"]) & (F.length("source_checksum") == 64)
        ).take(1))

        silver = september(delta(silver_path))
        self.assertEqual(silver.schema["FlightDate"].dataType, T.DateType())
        self.assertEqual(silver.schema["DayOfWeek"].dataType, T.IntegerType())
        self.assertEqual(silver.schema["ArrDelay"].dataType, T.DoubleType())
        self.assertEqual(silver.schema["Cancelled"].dataType, T.IntegerType())
        totals = silver.agg(
            F.count("*").alias("scheduled_flights"),
            F.count_if("is_completed").alias("completed_flights"),
            F.count_if("is_cancelled").alias("cancelled_flights"),
            F.count_if("is_diverted").alias("diverted_flights"),
            F.min("ArrDelay").alias("minimum_arrival_delay"),
        ).first()
        for key in ("scheduled_flights", "completed_flights", "cancelled_flights", "diverted_flights"):
            self.assertEqual(totals[key], EXPECTED[key])
        self.assertLess(totals["minimum_arrival_delay"], 0)
        quarantine = september(delta(data / "silver" / "quarantine"))
        report = september(delta(data / "silver" / "quality_report")).first()
        self.assertEqual(quarantine.count(), 0)
        self.assertEqual(report["bronze_rows"], report["silver_rows"] + report["quarantined_rows"])
        self.assertEqual(report["silver_rows"], totals["scheduled_flights"])
        self.assertIn("Tail_Number", report["null_percentages"])

        gold_paths = {path.name for path in (data / "gold").iterdir() if (path / "_delta_log").is_dir()}
        self.assertEqual(gold_paths, set(SCHEMAS))
        for name, columns in SCHEMAS.items():
            with self.subTest(table=name):
                gold = delta(data / "gold" / name)
                if name == "delay_reason":
                    self.assertFalse(gold.where(~F.col(TOTAL_CAUSE_MINUTES).eqNullSafe(reported_cause_minutes())).take(1))
                actual = gold.select(*columns)
                exported = (
                    spark.read.schema(actual.schema).option("header", True).option("escape", '"')
                    .option("mode", "FAILFAST").csv(str(OUTPUT_DIR / f"{name}.csv"))
                )
                self.assertFalse(actual.exceptAll(exported).union(exported.exceptAll(actual)).take(1))

    def test_dashboard_pages_and_real_filters(self):
        app = AppTest.from_file(str(ROOT / "app.py"), default_timeout=30).run()
        self.assertFalse(app.exception)
        app.multiselect(key="periods").set_value([PERIOD]).run()
        self.assertEqual([metric.value for metric in app.metric], ["22.86%", "8.15%", "0.85%", "+8.37 min"])
        code = sorted(self.september["airline_delay"]["airline_code"])[0]
        app.multiselect(key="airlines").set_value([code]).run()
        self.assertFalse(app.exception)
        selected = summarize(filter_rows(self.september["airline_delay"], airlines=[code])).iloc[0]
        self.assertEqual(app.metric[0].value, format_metric(selected["late_arrival_rate"], "late_arrival_rate"))

        for page in app.radio(key="page").options[1:]:
            with self.subTest(page=page):
                app.radio(key="page").set_value(page).run()
                self.assertFalse(app.exception)
                self.assertTrue(app.get("plotly_chart"))
        app.selectbox(key="airline_metric").set_value("completed_flights").run()
        self.assertFalse(app.exception)
        app.radio(key="page").set_value("Delay Reasons").run()
        app.radio(key="cause_scope").set_value("By airline").run()
        app.radio(key="cause_measure").set_value("minutes").run()
        self.assertFalse(app.exception)
        app.radio(key="page").set_value("Airport Hotspots").run()
        app.radio(key="airport_role").set_value("origin").run()
        self.assertTrue(any("subsequently arrived late" in text.value for text in app.caption))
        self.assertFalse(app.exception)

        app.radio(key="page").set_value("Route Hotspots").run()
        app.button(key="reset_filters").click().run()
        self.assertEqual(app.multiselect(key="airlines").value, [])
        app.selectbox(key="route_origin").set_value("LAX").run()
        app.selectbox(key="route_destination").set_value("JFK").run()
        source = self.tables["route_hotspots"].query("origin == 'LAX' and destination == 'JFK'")
        self.assertEqual(app.metric[0].value, format_metric(summarize(source).iloc[0]["late_arrival_rate"], "late_arrival_rate"))
        app.text_input(key="route_search").set_value("no-such-route").run()
        self.assertTrue(any("No data available" in info.value for info in app.info))
        self.assertFalse(app.exception)


if __name__ == "__main__":
    unittest.main()
