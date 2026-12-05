"""Pinned multi-service audit selection and coverage regressions."""
from copy import deepcopy
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import review_audit_evidence_set as audit
import review_engine_audit as engine
import review_gateway_audit_policy as gateway
from test_review_engine_audit import record as engine_record, encode as encode_engine
from test_review_gateway_audit import access, opened, closed, encode
from test_review_gateway_audit_policy import document, serialize, sha

SCRIPT = Path(audit.__file__)
ADMIN = "selected-admin"
VIEWER = "selected-viewer"


def engine_rows():
    return [engine_record(ADMIN, "ws_connect", {"role": "operator"}),
            engine_record(VIEWER, "ws_connect", {"role": "viewer"}),
            engine_record(ADMIN, "command", "Pause"),
            engine_record(VIEWER, "command_denied", "Pause"),
            engine_record(ADMIN, "command", "ResumeTrading"),
            engine_record(ADMIN, "command_denied", {"command": "ResumeTrading",
                                                     "reason": engine.HEALTH_REFUSAL})]


def manifest(digests):
    return {"schema_version": 1, "kind": "selected_engine_gateway_audit_set",
            "sha256": digests}


class ManifestTests(unittest.TestCase):
    def setUp(self):
        self.value = manifest({name: sha(name.encode()) for name in audit.FILES})

    def parse(self, value):
        raw = serialize(value)
        return audit.parse_manifest(raw, sha(raw))

    def test_exact_manifest_and_fixed_names(self):
        self.assertEqual(self.parse(self.value), self.value["sha256"])
        for mutation in (
            lambda v: v.update(schema_version=True),
            lambda v: v.update(schema_version=2),
            lambda v: v.update(kind="other"),
            lambda v: v.update(token="private"),
            lambda v: v.update(sha256=[]),
            lambda v: v["sha256"].pop("engine.jsonl"),
            lambda v: v["sha256"].update({"../engine.jsonl": "a"*64}),
            lambda v: v["sha256"].update({"gateway.jsonl": "A"*64}),
            lambda v: v["sha256"].update({"gateway.jsonl": True}),
        ):
            value = deepcopy(self.value)
            mutation(value)
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.parse(value)

    def test_manifest_exact_bytes_and_bounded_json(self):
        raw = serialize(self.value)
        for selected in ("0"*64, sha(raw).upper(), None, ""):
            with self.assertRaises(ValueError):
                audit.parse_manifest(raw, selected)
        for invalid in (b"", b"\xff", raw+b"{}", raw+b" "*4096,
                        raw.replace(b'"schema_version": 1', b'"schema_version": 1.0'),
                        raw.replace(b'"schema_version": 1', b'"schema_version": 1, "schema_version": 1'),
                        raw.replace(b'"schema_version": 1', b'"schema_version": NaN')):
            with self.subTest(raw=invalid[:80]), self.assertRaises(ValueError):
                audit.parse_manifest(invalid, sha(invalid))


class EvidenceTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.parent = Path(temp.name)
        self.root = self.parent/"selection"
        self.root.mkdir()
        self.write("engine.jsonl", encode_engine(engine_rows()))
        self.write("engine-roles.json", serialize({"schema_version": 1,
                   "actors": {ADMIN: "operator", VIEWER: "viewer"}}))
        self.write("gateway.jsonl", encode([access(), opened(), closed(),
                   access("metrics", "denied", False, 401)]))
        self.write("gateway-policy.json", serialize(document()))
        self.reselect()

    def write(self, name, raw):
        (self.root/name).write_bytes(raw)

    def reselect(self):
        self.digests = {name: sha((self.root/name).read_bytes()) for name in audit.FILES}
        self.raw = serialize(manifest(self.digests))
        self.write(audit.MANIFEST, self.raw)
        self.expected = sha(self.raw)

    def selected(self):
        return audit.verify(self.root, self.expected)

    def test_component_reports_match_standalone_reviews(self):
        result = self.selected()
        self.assertEqual(result, self.selected())
        self.assertEqual(result["manifest_sha256"], self.expected)
        self.assertEqual(result["selected_sha256"], self.digests)
        self.assertEqual(result["engine"], engine.review(
            self.root/"engine.jsonl", self.digests["engine.jsonl"],
            self.root/"engine-roles.json", self.digests["engine-roles.json"]))
        self.assertEqual(result["gateway"], gateway.review(
            self.root/"gateway.jsonl", self.digests["gateway.jsonl"],
            self.root/"gateway-policy.json", self.digests["gateway-policy.json"]))
        self.assertEqual(result["discrepancy_observed"], {"engine": False, "gateway": False})
        self.assertTrue(result["both_component_schemas_reviewed"])
        for key in ("runtime_configuration_verified", "cross_service_request_correlation_verified",
                    "command_application_verified", "audit_completeness_verified",
                    "independently_attested", "deployment_authorized"):
            self.assertIs(result[key], False)

    def test_coverage_reports_observations_not_absent_route_or_role_assurance(self):
        coverage = self.selected()["observed_coverage"]
        operator = coverage["engine_roles"]["operator"]
        viewer = coverage["engine_roles"]["viewer"]
        self.assertTrue(operator["matching_connection_observed"])
        self.assertTrue(viewer["matching_connection_observed"])
        self.assertEqual(operator["command_kinds_with_expected_observation"], ["Pause", "ResumeTrading"])
        self.assertEqual(viewer["command_kinds_with_expected_observation"], ["Pause"])
        self.assertIn("Halt", viewer["command_kinds_without_expected_observation"])
        routes = coverage["gateway_routes"]
        self.assertEqual(routes["metrics"], {"expected_mode": "bearer", "access_observed": True,
            "authorization_observed": False, "denial_observed": True, "matching_mode_observed": True})
        self.assertFalse(routes["dex-live"]["access_observed"])
        self.assertFalse(routes["dex-live"]["matching_mode_observed"])

    def test_discrepancies_are_separate_and_overlapping_engine_categories_not_summed(self):
        rows = engine_rows() + [engine_record("unlisted", "command", "Stop"),
                               engine_record(VIEWER, "command", "Pause")]
        self.write("engine.jsonl", encode_engine(rows))
        self.write("gateway.jsonl", encode([access(actor="anonymous")]))
        self.reselect()
        result = self.selected()
        self.assertEqual(result["discrepancy_observed"], {"engine": True, "gateway": True})
        discrepancies = result["engine"]["discrepancies"]
        self.assertEqual(discrepancies["unlisted_actor_records"], 1)
        self.assertEqual(discrepancies["command_records_without_preceding_actor_connection"], 1)
        self.assertEqual(discrepancies["pre_effect_commands_for_expected_viewers"], 1)
        self.assertEqual(result["gateway"]["policy_discrepancies"]["total_records"], 1)
        self.assertNotIn("total_records", discrepancies)

    def test_all_selected_files_remain_open_through_both_semantic_passes(self):
        descriptors = []
        init = gateway.SelectedInput.__init__
        original = engine.review_prepared
        def track(instance, *args):
            init(instance, *args)
            descriptors.extend((instance.parent, instance.fd))
        def inspect(*args):
            self.assertEqual(len(set(descriptors)), 10)
            for fd in descriptors:
                os.fstat(fd)
            return original(*args)
        with patch.object(gateway.SelectedInput, "__init__", track), patch.object(engine, "review_prepared", inspect):
            self.selected()
        for fd in descriptors:
            with self.assertRaises(OSError):
                os.fstat(fd)

    def test_descriptors_close_when_second_component_fails(self):
        descriptors = []
        init = gateway.SelectedInput.__init__
        def track(instance, *args):
            init(instance, *args)
            descriptors.extend((instance.parent, instance.fd))
        with patch.object(gateway.SelectedInput, "__init__", track), \
                patch.object(gateway, "review_prepared", side_effect=ValueError("fixture")), \
                self.assertRaises(ValueError):
            self.selected()
        self.assertEqual(len(set(descriptors)), 10)
        for fd in descriptors:
            with self.assertRaises(OSError):
                os.fstat(fd)

    def test_same_byte_replacement_of_any_member_refused(self):
        original = gateway.review_prepared
        for name in (audit.MANIFEST, *audit.FILES):
            path = self.root/name
            def swap(*args):
                result = original(*args)
                replacement = self.parent/"replacement"
                replacement.write_bytes(path.read_bytes())
                os.replace(replacement, path)
                return result
            with self.subTest(name=name), patch.object(gateway, "review_prepared", swap), self.assertRaises(ValueError):
                self.selected()

    def test_final_digest_pass_even_when_stat_times_coalesce(self):
        original = gateway.review_prepared
        identity = gateway.identity
        for name in (audit.MANIFEST, *audit.FILES):
            path = self.root/name
            saved = path.read_bytes()
            def mutate(*args):
                result = original(*args)
                path.write_bytes(bytes([saved[0]^1])+saved[1:])
                return result
            with self.subTest(name=name), patch.object(gateway, "identity",
                    side_effect=lambda info: identity(info)[:5]), \
                    patch.object(gateway, "review_prepared", mutate), self.assertRaises(ValueError):
                self.selected()
            path.write_bytes(saved)

    def test_root_replacement_refused(self):
        original = gateway.review_prepared
        def move(*args):
            result = original(*args)
            self.root.rename(self.parent/"moved")
            self.root.mkdir()
            return result
        with patch.object(gateway, "review_prepared", move), self.assertRaises((ValueError, OSError)):
            self.selected()

    def test_each_member_symlink_hardlink_and_fifo_refused(self):
        for name in (audit.MANIFEST, *audit.FILES):
            path = self.root/name
            saved = self.parent/"outside"
            path.rename(saved)
            try:
                for link in (lambda: path.symlink_to(saved), lambda: path.hardlink_to(saved),
                             lambda: os.mkfifo(path)):
                    link()
                    try:
                        with self.subTest(name=name), self.assertRaises((ValueError, OSError)):
                            self.selected()
                    finally:
                        path.unlink()
            finally:
                saved.rename(path)

    def test_manifest_or_member_digest_change_refused(self):
        self.write("engine-roles.json", (self.root/"engine-roles.json").read_bytes()+b" ")
        with self.assertRaises(ValueError):
            self.selected()
        self.reselect()
        self.assertTrue(self.selected()["selected_bytes_verified"])
        self.write(audit.MANIFEST, self.raw+b" ")
        with self.assertRaises(ValueError):
            self.selected()

    def test_reselected_malformed_component_still_refused(self):
        for name, raw in (("engine.jsonl", b"{}\n"), ("gateway.jsonl", b"{}\n"),
                          ("engine-roles.json", b"{}"), ("gateway-policy.json", b"{}")):
            path = self.root/name
            saved = path.read_bytes()
            self.write(name, raw)
            self.reselect()
            with self.subTest(name=name), self.assertRaises(ValueError):
                self.selected()
            self.write(name, saved)
            self.reselect()

    def test_cli_redacts_refusal_and_success_does_not_emit_actor_names(self):
        args = [sys.executable, "-B", str(SCRIPT), str(self.root), "--sha256", self.expected]
        success = subprocess.run(args, capture_output=True, text=True, timeout=5)
        self.assertEqual(success.returncode, 0, success.stderr)
        self.assertEqual(json.loads(success.stdout), self.selected())
        for secret in (ADMIN, VIEWER):
            self.assertNotIn(secret, success.stdout)
        self.write("engine-roles.json", b'{"token":"fixture-private-secret"}')
        self.reselect()
        args[-1] = self.expected
        refused = subprocess.run(args, capture_output=True, text=True, timeout=5)
        self.assertEqual(refused.returncode, 1)
        self.assertEqual(refused.stdout, "")
        self.assertNotIn("fixture-private-secret", refused.stderr)
        self.assertNotIn(str(self.root), refused.stderr)

    def test_engine_standalone_now_keeps_policy_pinned_during_log_review(self):
        original = engine.Accumulator.report
        path = self.root/"engine-roles.json"
        def replace(accumulator, selected):
            result = original(accumulator, selected)
            replacement = self.parent/"replacement"
            replacement.write_bytes(path.read_bytes())
            os.replace(replacement, path)
            return result
        with patch.object(engine.Accumulator, "report", replace), self.assertRaises(ValueError):
            engine.review(self.root/"engine.jsonl", self.digests["engine.jsonl"],
                          path, self.digests["engine-roles.json"])


if __name__ == "__main__":
    unittest.main()
