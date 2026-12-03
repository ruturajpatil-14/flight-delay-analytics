"""Source fidelity and repeat-ingestion checks for Bronze."""

import csv
import hashlib
import tempfile
import unittest
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import types as T

from src.ingestion.build_bronze import METADATA, REQUIRED, build_bronze, inspect_source
from src.session import start_spark


def write_source(path, *, trailing="", count=2):
    header = [*REQUIRED, "TestNote", ""]
    source = {"Year": "2026", "Month": "9", "CRSDepTime": "0600", "ArrDelay": "-20.00",
              "Tail_Number": "  N1AA  ", "TestNote": 'First line\nSecond line "quoted"'}
    row = [source.get(col, "") for col in header[:-1]] + [trailing]
    with path.open("w", newline="", encoding="utf-8") as out:
        csv.writer(out, lineterminator="\n").writerows([header, *([row] * count)])


class BronzeTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.raw = Path(temporary.name) / "raw"
        self.raw.mkdir()
        self.bronze = self.raw.parent / "bronze"
        self.source = self.raw / "september.csv"

    def test_inspection_handles_multiline_and_rejects_nonempty_unnamed_field(self):
        write_source(self.source)
        inspected = inspect_source(self.source)
        self.assertEqual(inspected.checksum, hashlib.sha256(self.source.read_bytes()).hexdigest())
        self.assertEqual(inspected.row_count, 2)
        self.assertTrue(inspected.multiline)
        self.assertIn("TestNote", inspected.notes)

        write_source(self.source, trailing="not part of the BTS header")
        with self.assertRaisesRegex(ValueError, "empty trailing field"):
            inspect_source(self.source)

    def test_preserves_duplicates_and_reuses_a_versioned_snapshot(self):
        write_source(self.source)
        original = self.source.read_bytes()
        spark = start_spark()
        try:
            first = build_bronze(spark, self.raw, self.bronze, "first")
            self.assertEqual(set(first.columns), {*REQUIRED, "TestNote", *METADATA})
            for name in REQUIRED:
                self.assertIsInstance(first.schema[name].dataType, T.StringType)
            rows = first.select("ArrDelay", "Tail_Number", "CRSDepTime", "TestNote", "CarrierDelay").collect()
            self.assertEqual(len(rows), 2)
            self.assertEqual(tuple(rows[0]), ("-20.00", "  N1AA  ", "0600", 'First line\nSecond line "quoted"', None))
            self.assertEqual(rows[0], rows[1])

            second = build_bronze(spark, self.raw, self.bronze, "second")
            self.assertEqual(second.count(), 2)
            self.assertEqual(second.select("ingestion_run_id").distinct().first()[0], "first")
            history = DeltaTable.forPath(spark, str(self.bronze / "flights")).history()
            self.assertEqual(history.count(), 1)
            audit = spark.read.format("delta").load(str(self.bronze / "ingestion_log")).orderBy("logged_at")
            self.assertEqual(
                [(row["status"], row["row_count"], row["bronze_version"]) for row in audit.collect()],
                [("INGESTED", 2, 0), ("REUSED", 2, 0)],
            )
            self.assertEqual(self.source.read_bytes(), original)

            write_source(self.source, count=1)
            third = build_bronze(spark, self.raw, self.bronze, "third")
            self.assertEqual(third.count(), 1)
            self.assertEqual(third.select("ingestion_run_id").first()[0], "third")
            self.assertEqual(DeltaTable.forPath(spark, str(self.bronze / "flights")).history().count(), 2)
        finally:
            spark.stop()
