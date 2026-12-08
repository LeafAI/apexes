"""Strict quiescent comparison over two independently pinned audit bundles."""
import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import compare_jetstream_inbox_quiescent as compare
import jetstream_inbox_audit_bundle as bundle
from test_review_jetstream_inbox_audit import IDENTITY, POLICY, STATUSES, encode, fixture, sha


class CompareTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.values, self.prior = fixture(count=3, selected=3, floor=3)

    def publish(self, name, values=None, prior=None):
        source = self.root / (name + "-source")
        source.mkdir(mode=0o700)
        selections = {}
        for role, raw in encode(values if values is not None else self.values).items():
            path = source / (role + ".json")
            path.write_bytes(raw)
            selections[role] = (path, sha(raw))
        destination = self.root / name
        result = bundle.publish_bundle(destination, selections, STATUSES, IDENTITY,
                                       POLICY, self.prior if prior is None else prior)
        return destination, result["manifest_sha256"]

    def compare(self, first, second, **kwargs):
        return compare.compare(first, second, kwargs.get("selected", IDENTITY),
                               kwargs.get("policy", POLICY), kwargs.get("prior", self.prior))

    def change_progress(self, **fields):
        values = copy.deepcopy(self.values)
        for role in ("ack", "retained"):
            values[role]["observation"]["progress"].update(fields)
        return values

    def test_identical_selected_bytes_are_not_independent_execution_proof(self):
        before, after = self.publish("before"), self.publish("after")
        self.assertEqual(before[1], after[1])
        result = self.compare(before, after)
        self.assertTrue(result["recorded_quiescent_prefix_agrees"])
        self.assertTrue(result["separate_directory_identities_verified"])
        self.assertTrue(result["selected_bytes_agree"])
        self.assertEqual(result["committed_high_water"], 3)
        self.assertEqual(result["recorded_progress"]["ack_floor_stream_sequence"], 6)
        self.assertTrue(result["staging_present"])
        for flag in ("independent_execution_verified", "restart_occurred_verified",
                     "durable_ack_survival_verified", "broker_provenance_verified",
                     "atomic_snapshot_verified", "physical_multi_host_qualified",
                     "cleanup_authorized", "resume_authorized", "deployment_authorized"):
            self.assertIs(result[flag], False)

    def test_same_directory_is_not_two_observations(self):
        before = self.publish("before")
        with self.assertRaisesRegex(ValueError, "same directory"):
            self.compare(before, before)
        with self.assertRaisesRegex(ValueError, "same directory"):
            self.compare(before, (before[0] / ".." / before[0].name, before[1]))

    def test_independent_pins_and_scope_are_required(self):
        before, after = self.publish("before"), self.publish("after")
        with self.assertRaises(ValueError):
            self.compare(before, (after[0], "a" * 64))
        with self.assertRaises(ValueError):
            self.compare(before, after, selected={**IDENTITY, "symbol": "ETHUSDT"})
        with self.assertRaises(ValueError):
            self.compare(before, after, policy="f" * 64)

    def test_pending_delivery_and_ack_work_refuse(self):
        for index, fields in enumerate(({"num_pending": 1}, {"num_ack_pending": 1})):
            values = self.change_progress(**fields)
            before = self.publish(f"before{index}", values)
            after = self.publish(f"after{index}", values)
            with self.subTest(fields=fields), self.assertRaisesRegex(ValueError, "pending"):
                self.compare(before, after)

    def test_partial_prefix_and_unacknowledged_tail_refuse(self):
        for index, (selected, floor) in enumerate(((2, 2), (3, 2))):
            values, prior = fixture(count=3, selected=selected, floor=floor)
            before = self.publish(f"before{index}", values, prior)
            after = self.publish(f"after{index}", values, prior)
            with self.subTest(selected=selected, floor=floor), self.assertRaises(ValueError):
                self.compare(before, after, prior=prior)

    def test_different_delivered_counter_refuses_even_if_floor_matches(self):
        for index, fields in enumerate(({"delivered_consumer_sequence": 4},
                                         {"delivered_stream_sequence": 7})):
            values = self.change_progress(**fields)
            before = self.publish(f"before{index}", values)
            after = self.publish(f"after{index}", values)
            with self.subTest(fields=fields), self.assertRaisesRegex(ValueError, "delivered"):
                self.compare(before, after)

    def test_different_quiescent_observed_counters_refuse(self):
        before = self.publish("before")
        after = self.publish("after", self.change_progress(num_redelivered=1))
        with self.assertRaisesRegex(ValueError, "bytes differ"):
            self.compare(before, after)

    def test_changed_staging_presence_refuses(self):
        values = copy.deepcopy(self.values)
        values["local"]["staging_present"] = False
        for role in ("ack", "retained"):
            values[role]["observation"]["staging_present"] = False
        before, after = self.publish("before"), self.publish("after", values)
        with self.assertRaisesRegex(ValueError, "bytes differ"):
            self.compare(before, after)

    def test_rechecks_first_bundle_during_second_review(self):
        before, after = self.publish("before"), self.publish("after")
        actual = bundle.review_bundle_in_stack

        def replace_first(stack, directory, *args):
            result = actual(stack, directory, *args)
            if Path(directory) == after[0]:
                path = before[0] / "local.json"
                replacement = before[0] / "replacement"
                replacement.write_bytes(path.read_bytes())
                replacement.chmod(0o600)
                replacement.replace(path)
            return result

        with patch.object(bundle, "review_bundle_in_stack", side_effect=replace_first):
            with self.assertRaises(ValueError):
                self.compare(before, after)

    def test_cli_only_reports_selected_metadata(self):
        before, after = self.publish("before"), self.publish("after")
        cmd = [sys.executable, "-B", str(Path(compare.__file__)),
               "--before", str(before[0]), before[1],
               "--after", str(after[0]), after[1],
               "--policy-sha256", POLICY, "--checkpoint-count", str(self.prior["count"]),
               "--checkpoint-sha256", self.prior["sha256"]]
        for field, value in IDENTITY.items():
            cmd.extend(("--" + field, value))
        good = subprocess.run(cmd, capture_output=True, timeout=10)
        self.assertEqual(good.returncode, 0, good.stderr)
        self.assertTrue(json.loads(good.stdout)["recorded_quiescent_prefix_agrees"])
        self.assertNotIn(str(self.root).encode(), good.stdout)
        self.assertNotIn(b"event-1", good.stdout)
        cmd[8] = "f" * 64
        bad = subprocess.run(cmd, capture_output=True, timeout=10)
        self.assertEqual(bad.returncode, 1, bad.stderr)
        self.assertEqual(bad.stdout, b"")
        self.assertEqual(bad.stderr, b"quiescent inbox comparison refused\n")


if __name__ == "__main__":
    unittest.main()
