"""Exercise guards and cleanup without making cloud calls."""

import os
import unittest
from unittest.mock import Mock, patch

from deploy.aws.cloud_batch import LOCK_KEY, cleanup, compare_catalog, require_approval, reserve_writer, timeout_minutes


class AWSBatchTests(unittest.TestCase):
    def test_cloud_disabled_by_default_and_limited_to_two_approved_ids(self):
        with patch.dict(os.environ, {}, clear=True), self.assertRaisesRegex(ValueError, "explicit approval"):
            require_approval("batch-one")
        with patch.dict(os.environ, {"FLIGHT_AWS_APPROVED": "1", "FLIGHT_AWS_APPROVED_RUN_IDS": "one,two,three"}):
            with self.assertRaises(ValueError):
                require_approval("one")
        with patch.dict(os.environ, {"FLIGHT_AWS_APPROVED": "1", "FLIGHT_AWS_APPROVED_RUN_IDS": "one,two",
                                     "FLIGHT_AWS_TIMEOUT_MINUTES": "91"}):
            require_approval("one")
            with self.assertRaises(ValueError):
                timeout_minutes()

    def test_pending_month_is_selected_even_if_the_checksum_was_restored(self):
        catalog = [{"name": "aug.csv", "period": "2026-08", "sha256": "a", "bytes": 20},
                   {"name": "sep.csv", "period": "2026-09", "sha256": "b", "bytes": 20}]
        active = {"run_id": "one", "processed_sources": [{"year": 2026, "month": 8, "sha256": "a"}]}
        self.assertEqual(compare_catalog(catalog, active)["changed_periods"], ["2026-09"])
        pending = {"base_run_id": "one", "periods": ["2026-08"]}
        result = compare_catalog(catalog, active, pending)
        self.assertEqual(result["changed_periods"], ["2026-08", "2026-09"])
        with self.assertRaisesRegex(ValueError, "interrupted months 2026-08"):
            compare_catalog(catalog[1:], active, pending)
        self.assertEqual(compare_catalog(catalog, {**active, "run_id": "two"}, pending)["changed_periods"], ["2026-09"])

    def test_s3_writer_lock_refuses_competing_run(self):
        aws = Mock()
        aws.put_json.return_value = False
        aws.read_object.return_value = ({"run_id": "one", "worker_stack": "stack-one", "timeout_minutes": 70}, 'etag')
        with self.assertRaisesRegex(ValueError, "Another run owns the writer lock"):
            reserve_writer(aws, "private-test-lake", {"run_id": "two", "worker_stack": "stack-two", "timeout_minutes": 70})
        self.assertTrue(aws.put_json.call_args.kwargs["immutable"])

    def test_cleanup_refuses_foreign_stack_and_preserves_foreign_lock(self):
        aws = Mock()
        aws.stack.return_value = {"Tags": [{"Key": "LakehouseStack", "Value": "foreign"}]}
        with self.assertRaisesRegex(ValueError, "tags do not match"):
            cleanup(aws, "private-test-lake", "lake", "worker", "job")
        aws.run.assert_not_called()
        aws.stack.return_value = None
        aws.read_object.return_value = ({"worker_stack": "worker", "run_id": "foreign"}, "etag")
        self.assertFalse(cleanup(aws, "private-test-lake", "lake", "worker", "job")["lock_released"])
        aws.run.assert_not_called()

    def test_cleanup_waits_for_owned_worker_before_releasing_its_lock(self):
        aws = Mock()
        aws.stack.return_value = {
            "Tags": [{"Key": "LakehouseStack", "Value": "lake"}, {"Key": "BatchRun", "Value": "job"}],
            "StackStatus": "CREATE_COMPLETE", "StackId": "worker-stack-id",
        }
        aws.read_object.return_value = ({"worker_stack": "worker", "run_id": "job"}, '"etag"')
        self.assertTrue(cleanup(aws, "private-test-lake", "lake", "worker", "job")["lock_released"])
        self.assertEqual([call.args for call in aws.run.call_args_list], [
            ("cloudformation", "delete-stack", "--stack-name", "worker-stack-id"),
            ("cloudformation", "wait", "stack-delete-complete", "--stack-name", "worker-stack-id"),
            ("s3api", "delete-object", "--bucket", "private-test-lake", "--key", LOCK_KEY, "--if-match", '"etag"'),
        ])


if __name__ == "__main__":
    unittest.main()
