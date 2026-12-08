"""Pending-tail comparison contract and paired evidence custody regressions."""
import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import compare_jetstream_inbox_pending_tail as compare
import jetstream_inbox_audit_bundle as bundle
from test_review_jetstream_inbox_audit import IDENTITY, POLICY, STATUSES, encode, fixture, sha


def pair(count=3, selected=None):
    selected = count if selected is None else selected
    first, prior = fixture(count=count, selected=selected, floor=count - 1)
    second, _ = fixture(count=count, selected=selected, floor=count)
    for values in (first, second):
        values["local"]["staging_present"] = False
        for role in ("ack", "retained"):
            values[role]["observation"]["staging_present"] = False
    for role in ("ack", "retained"):
        second[role]["observation"]["progress"].update(
            ack_floor_consumer_sequence=count + 1, delivered_consumer_sequence=count + 1)
    return first, second, prior


def progress(values, **fields):
    for role in ("ack", "retained"):
        values[role]["observation"]["progress"].update(fields)


def stage(values):
    values["local"]["staging_present"] = True
    for role in ("ack", "retained"):
        values[role]["observation"]["staging_present"] = True


class PendingTailTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.serial = 0

    def publish(self, values, prior):
        self.serial += 1
        source = self.root / f"source-{self.serial}"
        source.mkdir(mode=0o700)
        selections = {}
        for role, raw in encode(values).items():
            path = source / role
            path.write_bytes(raw)
            selections[role] = (path, sha(raw))
        destination = self.root / f"bundle-{self.serial}"
        receipt = bundle.publish_bundle(destination, selections, STATUSES, IDENTITY, POLICY, prior)
        return destination, receipt["manifest_sha256"]

    def verify(self, first, second, prior):
        return compare.compare(self.publish(first, prior), self.publish(second, prior),
                               IDENTITY, POLICY, prior)

    def test_single_pending_tail_and_exact_replay_coordinates(self):
        for count in (1, 3, 8):
            with self.subTest(count=count):
                first, second, prior = pair(count)
                result = self.verify(first, second, prior)
                self.assertEqual(result["selected_tail"]["producer_sequence"], count)
                self.assertEqual(result["selected_tail"]["stream_sequence"], 2 * count)
                self.assertEqual(result["additional_recorded_consumer_deliveries"], 1)
                self.assertTrue(result["committed_snapshot_unchanged"])
                self.assertTrue(result["recorded_pending_tail_to_acknowledged"])
                for flag in ("independent_execution_verified", "restart_occurred_verified",
                             "redelivery_identity_independently_verified", "causal_ack_verified",
                             "durable_ack_survival_verified", "physical_multi_host_qualified",
                             "cleanup_authorized", "resume_authorized", "deployment_authorized"):
                    self.assertIs(result[flag], False)

    def test_multiple_additional_recorded_deliveries_not_inferred_as_single_replay(self):
        first, second, prior = pair()
        progress(second, ack_floor_consumer_sequence=7, delivered_consumer_sequence=7)
        result = self.verify(first, second, prior)
        self.assertEqual(result["additional_recorded_consumer_deliveries"], 4)
        self.assertFalse(result["redelivery_identity_independently_verified"])

    def test_partial_checkpoint_refuses(self):
        first, second, prior = pair(selected=2)
        with self.assertRaisesRegex(ValueError, "cover committed"):
            self.verify(first, second, prior)

    def test_uncertain_stage_before_or_after_refuses(self):
        for side in (0, 1):
            first, second, prior = pair()
            stage((first, second)[side])
            with self.assertRaisesRegex(ValueError, "staging"):
                self.verify(first, second, prior)

    def test_pending_or_undelivered_work_must_be_exact(self):
        for fields in ({"num_ack_pending": 0}, {"num_pending": 1}):
            first, second, prior = pair()
            progress(first, **fields)
            with self.subTest(fields=fields), self.assertRaisesRegex(ValueError, "exactly one"):
                self.verify(first, second, prior)
        first, second, prior = pair()
        progress(second, num_ack_pending=1)
        with self.assertRaisesRegex(ValueError, "pending work"):
            self.verify(first, second, prior)

    def test_delivered_stream_must_be_selected_tail(self):
        first, second, prior = pair()
        progress(first, delivered_stream_sequence=7)
        with self.assertRaisesRegex(ValueError, "last recorded delivery"):
            self.verify(first, second, prior)

    def test_penultimate_floor_must_map(self):
        first, second, prior = pair()
        wrong, _ = fixture(count=3, selected=3, floor=1)
        wrong["local"]["staging_present"] = False
        for role in ("ack", "retained"):
            wrong[role]["observation"]["staging_present"] = False
        with self.assertRaisesRegex(ValueError, "penultimate"):
            self.verify(wrong, second, prior)

    def test_ack_without_additional_delivery_refuses(self):
        first, second, prior = pair()
        progress(second, ack_floor_consumer_sequence=3, delivered_consumer_sequence=3)
        with self.assertRaisesRegex(ValueError, "additional"):
            self.verify(first, second, prior)

    def test_after_must_have_no_redelivery_or_different_delivered_floor(self):
        first, second, prior = pair()
        progress(second, num_redelivered=1)
        with self.assertRaisesRegex(ValueError, "redelivery remains"):
            self.verify(first, second, prior)
        first, second, prior = pair()
        progress(second, delivered_consumer_sequence=5)
        with self.assertRaisesRegex(ValueError, "delivered prefix"):
            self.verify(first, second, prior)

    def test_changed_retained_coordinates_refuse_even_when_individually_consistent(self):
        first, second, prior = pair()
        second["retained"]["observation"]["rows"][0]["stream_sequence"] = 1
        with self.assertRaisesRegex(ValueError, "mapping changed"):
            self.verify(first, second, prior)

    def test_reversed_order_and_same_directory_refuse(self):
        first, second, prior = pair()
        before, after = self.publish(first, prior), self.publish(second, prior)
        with self.assertRaises(ValueError):
            compare.compare(after, before, IDENTITY, POLICY, prior)
        with self.assertRaisesRegex(ValueError, "same directory"):
            compare.compare(before, before, IDENTITY, POLICY, prior)

    def test_both_pins_and_original_selection_are_mandatory(self):
        first, second, prior = pair()
        before, after = self.publish(first, prior), self.publish(second, prior)
        for b, a in (((before[0], "f" * 64), after), (before, (after[0], "f" * 64))):
            with self.assertRaises(ValueError):
                compare.compare(b, a, IDENTITY, POLICY, prior)
        with self.assertRaises(ValueError):
            compare.compare(before, after, IDENTITY, "f" * 64, prior)

    def test_first_bundle_rechecked_after_second_review(self):
        first, second, prior = pair()
        before, after = self.publish(first, prior), self.publish(second, prior)
        actual = bundle.review_bundle_in_stack

        def replace_first(stack, directory, *args):
            result = actual(stack, directory, *args)
            if Path(directory) == after[0]:
                path = before[0] / "ack.json"
                replacement = before[0] / "replacement"
                replacement.write_bytes(path.read_bytes())
                replacement.chmod(0o600)
                replacement.replace(path)
            return result

        with patch.object(bundle, "review_bundle_in_stack", side_effect=replace_first):
            with self.assertRaises(ValueError):
                compare.compare(before, after, IDENTITY, POLICY, prior)

    def test_cli_no_payload_paths_or_success_on_refusal(self):
        first, second, prior = pair()
        before, after = self.publish(first, prior), self.publish(second, prior)
        cmd = [sys.executable, "-B", str(Path(compare.__file__)),
               "--before", str(before[0]), before[1],
               "--after", str(after[0]), after[1],
               "--policy-sha256", POLICY, "--checkpoint-count", str(prior["count"]),
               "--checkpoint-sha256", prior["sha256"]]
        for field, value in IDENTITY.items():
            cmd.extend(("--" + field, value))
        good = subprocess.run(cmd, capture_output=True, timeout=10)
        self.assertEqual(good.returncode, 0, good.stderr)
        self.assertTrue(json.loads(good.stdout)["recorded_pending_tail_to_acknowledged"])
        self.assertNotIn(str(self.root).encode(), good.stdout)
        self.assertNotIn(b"event-1", good.stdout)
        cmd[8] = "f" * 64
        bad = subprocess.run(cmd, capture_output=True, timeout=10)
        self.assertEqual(bad.returncode, 1, bad.stderr)
        self.assertEqual(bad.stdout, b"")
        self.assertEqual(bad.stderr, b"pending-tail inbox comparison refused\n")


if __name__ == "__main__":
    unittest.main()
