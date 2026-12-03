"""Exercise scheduler decisions and recovery without AWS or Vercel access."""

import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from orchestration.publish import deploy
from orchestration.refresh import Refresh, SKIP, execute
from orchestration.sources import read_json, stage_sources, write_json
from sync_bts import record
from tests.test_pipeline import write_month


class RefreshTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.raw = self.root / "data" / "raw"
        self.raw.mkdir(parents=True)
        write_month(self.raw / "september.csv", 9, [{}])

    def test_dry_run_reports_october_without_download(self):
        work = self.root / "dry"
        with patch("orchestration.sources.discover", return_value={10: "https://example.test/october.zip"}), \
             patch("orchestration.sources.archive_revision", return_value={"ETag": "v1"}), \
             patch("orchestration.sources.download") as download:
            result = stage_sources(self.root, work, dry_run=True)
        download.assert_not_called()
        self.assertEqual(result["archive_updates"], ["2026-10"])
        self.assertEqual(list(result["checksums"]), ["2026-09"])

    def test_archive_revision_preserves_original_source_and_unchanged_months(self):
        def revised(url, month, directory):
            source = directory / "sept-revision.csv"
            write_month(source, month, [{}, {}])
            return record(source)

        with patch("orchestration.sources.discover", return_value={9: "https://example.test/september.zip"}), \
             patch("orchestration.sources.archive_revision", side_effect=[{"ETag": "v1"}, {"ETag": "v2"}, {"ETag": "v2"}]), \
             patch("orchestration.sources.download", side_effect=revised) as downloader:
            original = stage_sources(self.root, self.root / "one")
            new = stage_sources(self.root, self.root / "two")
            repeat = stage_sources(self.root, self.root / "three")
        downloader.assert_called_once()
        self.assertEqual(new["archive_updates"], ["2026-09"])
        self.assertEqual(repeat["archive_updates"], [])
        self.assertNotEqual(original["checksums"], new["checksums"])
        self.assertEqual(new["checksums"], repeat["checksums"])
        self.assertEqual(record(self.raw / "september.csv")["checksum"], original["checksums"]["2026-09"])

    def test_unchanged_local_plan_skips_expensive_processing(self):
        refresh = Refresh(self.root, "november-unchanged", "local")
        def plan(result, flag):
            self.assertEqual(flag, "--dry-run")
            write_json(result, {"changed_periods": []})

        with patch.object(refresh, "pipeline", side_effect=plan) as called:
            self.assertEqual(execute(refresh, "detect_changes"), SKIP)
        self.assertEqual(called.call_count, 1)
        self.assertEqual(execute(refresh, "cleanup"), 0)
        self.assertEqual(execute(refresh, "record_execution"), 0)
        self.assertEqual(read_json(refresh.work / "summary.json")["status"], "skipped")

    def test_aws_cannot_stage_without_approval(self):
        refresh = Refresh(self.root, "cloud-blocked", "aws")
        write_json(refresh.work / "detect_changes.json", {"details": {"worker_run_id": "test-1"}})
        with patch.dict(os.environ, {"FLIGHT_AWS_APPROVED": "0"}), patch.object(refresh, "batch") as cloud:
            with self.assertRaisesRegex(ValueError, "AWS approval is required"):
                execute(refresh, "process")
            execute(refresh, "cleanup")
        cloud.assert_not_called()
        with self.assertRaisesRegex(ValueError, "process"):
            execute(refresh, "record_execution")

    def test_cloud_wait_failure_still_cleans_up_and_records_failure(self):
        refresh = Refresh(self.root, "cloud-failure", "aws")
        write_json(refresh.work / "detect_changes.json", {"details": {"worker_run_id": "test-2"}})
        with patch.dict(os.environ, {"FLIGHT_AWS_APPROVED": "1", "FLIGHT_AWS_APPROVED_RUN_IDS": "test-2"}), \
             patch.object(refresh, "batch", side_effect=[None, None, subprocess.CalledProcessError(2, "wait"), None]) as cloud:
            with self.assertRaises(subprocess.CalledProcessError):
                execute(refresh, "process")
            execute(refresh, "cleanup")
        self.assertEqual([call.args for call in cloud.call_args_list], [
            ("test-2", "stage"), ("test-2", "start"), ("test-2", "wait"), ("test-2", "cleanup"),
        ])
        with self.assertRaisesRegex(ValueError, "process"):
            execute(refresh, "record_execution")

    def test_cloud_reuses_successful_unpublished_run(self):
        refresh = Refresh(self.root, "resume-publication", "aws")
        with patch.object(refresh, "batch", return_value='{"changed_periods": [], "latest_run_id": "completed"}'), \
             patch.dict(os.environ, {"FLIGHT_VERCEL_APPROVED": "1"}):
            self.assertEqual(execute(refresh, "detect_changes"), 0)
        with patch.object(refresh, "batch") as cloud:
            details = refresh.process()
        cloud.assert_called_once_with("completed", "fetch", refresh.work / "aws-release")
        self.assertEqual(details["aws_run_id"], "completed")

    def test_preapproved_schedule_uses_named_id_only_for_the_expected_month(self):
        with patch.dict(os.environ, {"FLIGHT_AWS_SCHEDULED_PERIOD": "2026-10"}):
            refresh = Refresh(self.root, "scheduled", "aws")
        plans = ['{"changed_periods": ["2026-10"], "candidate_hash": "ten"}',
                 '{"changed_periods": ["2026-09", "2026-10"], "candidate_hash": "both"}']
        with patch.object(refresh, "batch", side_effect=plans):
            self.assertEqual(refresh.detect()[0]["worker_run_id"], "refresh-2026-10")
            self.assertEqual(refresh.detect()[0]["worker_run_id"], "refresh-both")

    def test_invalid_exports_cannot_reach_a_publication(self):
        refresh = Refresh(self.root, "bad-gold", "aws")
        write_json(refresh.work / "process.json", {"details": {"origin": "AWS EC2", "exports": str(self.root)}})
        with patch.object(refresh, "command", side_effect=subprocess.CalledProcessError(2, "release")), \
             patch("orchestration.refresh.publish.deploy") as send:
            with self.assertRaises(subprocess.CalledProcessError):
                execute(refresh, "verify_release")
        send.assert_not_called()

    def test_vercel_never_promotes_a_failed_build(self):
        frontend = self.root / "frontend"
        write_json(frontend / ".vercel" / "project.json", {"projectId": "project", "orgId": "hobby"})
        assets = self.root / "assets"
        write_json(assets / "manifest.json", {"releaseId": "example"})
        teams = '{"teams": [{"id": "hobby", "billing": {"plan": "hobby"}}]}'
        build = '{"status": "error", "deployment": {"readyState": "ERROR"}}'
        with patch.dict(os.environ, {"VERCEL_TOKEN": "test-token"}), \
             patch("orchestration.publish.vercel", side_effect=[teams, build]) as cli:
            with self.assertRaisesRegex(ValueError, "did not build a ready candidate"):
                deploy(self.root, assets, "https://portfolio.vercel.app")
        self.assertEqual(cli.call_count, 2)
        self.assertIn("--skip-domain", cli.call_args.args)


if __name__ == "__main__":
    unittest.main()
