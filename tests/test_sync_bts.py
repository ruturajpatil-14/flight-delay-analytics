import io
import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from zipfile import ZipFile

import sync_bts as bts
from tests.test_pipeline import write_month
from src.contracts import SCHEMAS


class SyncTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.raw = self.root / "data/raw"
        self.raw.mkdir(parents=True)
        write_month(self.raw / "september.csv", 9, [{}])

    def archive(self, month):
        source = self.root / "monthly.csv"
        write_month(source, month, [{}])
        buf = io.BytesIO()
        with ZipFile(buf, "w") as zipped:
            zipped.write(source, "original.csv")
        buf.seek(0)
        return buf

    def test_only_2026_reporting_carrier_links(self):
        parser = bts.ReleaseLinks()
        for year, month, suffix in [(2025, 8, "1987_present"), (2026, 9, "(1987_present)"),
                                    (2026, 10, "1987_present"), (2027, 1, "1987_present")]:
            parser.feed(f'<a href="/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_{suffix}_{year}_{month}.zip">BTS</a>')
        self.assertEqual(set(parser.months), {9, 10})

    def test_wrong_month_never_published(self):
        with patch.object(bts, "urlopen", return_value=self.archive(8)), self.assertRaises(ValueError):
            bts.download("october", 10, self.raw)
        self.assertEqual([p.name for p in self.raw.iterdir()], ["september.csv"])

    def test_retry_after_october_arrives(self):
        older = self.raw / "older.csv"
        older.write_text((self.raw / "september.csv").read_text().replace("2026", "2025"))
        def successful_pipeline(command, **kwargs):
            names = {p.name for p in Path(command[-1]).glob("*.csv")}
            self.assertEqual(names, {"september.csv", "On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2026_10.csv"})
            (self.root / "output").mkdir()
            for name in SCHEMAS:
                (self.root / "output" / f"{name}.csv").touch()
        with patch.object(bts, "discover", return_value={9: "september", 10: "october"}), \
                patch.object(bts, "urlopen", return_value=self.archive(10)) as fetch, \
                patch.object(bts.subprocess, "run", side_effect=subprocess.CalledProcessError(1, "spark")) as pipeline:
            with self.assertRaises(subprocess.CalledProcessError):
                bts.sync(self.root)
            state = json.loads((self.raw.parent / ".bts-2026.json").read_text())
            self.assertEqual(len(state["files"]), 3)
            self.assertNotIn("processed", state)
            pipeline.side_effect = successful_pipeline
            bts.sync(self.root)
            bts.sync(self.root)
            fetch.assert_called_once_with("october", timeout=120)
            self.assertEqual(pipeline.call_count, 2)

    def test_duplicate_existing_month(self):
        (self.raw / "duplicate.csv").write_bytes((self.raw / "september.csv").read_bytes())
        with self.assertRaisesRegex(ValueError, "Two raw files"):
            bts.sync(self.root)
