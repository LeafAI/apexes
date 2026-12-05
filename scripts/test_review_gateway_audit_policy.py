"""Credential-free gateway policy review and selected-input regressions."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import review_gateway_audit as common
import review_gateway_audit_policy as policy
from test_review_gateway_audit import FIRST, SECOND, access, opened, closed, encode

SCRIPT = Path(__file__).with_name("review_gateway_audit_policy.py")


def sha(data):
    return hashlib.sha256(data).hexdigest()


def document(**changes):
    return {"schema_version": 1, "routes": {
        "market": "bearer", "metrics": "bearer",
        "dex-history": "absent", "dex-live": "absent", **changes,
    }}


def serialize(value):
    return json.dumps(value, sort_keys=True).encode()


class PolicyTests(unittest.TestCase):
    def parse(self, value):
        raw = serialize(value)
        return policy.parse_policy(raw, sha(raw))

    def test_all_supported_modes(self):
        for market in policy.MODES:
            for metrics in ("absent", "bearer"):
                for history in ("absent", "bearer"):
                    for live in ("absent", "bearer"):
                        value = document(market=market, metrics=metrics,
                                         **{"dex-history": history, "dex-live": live})
                        self.assertEqual(self.parse(value), value["routes"])

    def test_schema_requires_exact_routes_and_no_credentials(self):
        good = document()
        cases = [
            {}, [], dict(good, schema_version=True), dict(good, schema_version=2),
            dict(good, schema_version="1"), dict(good, token="private"),
            dict(good, routes=[]), dict(good, routes=None),
            dict(good, routes={k: v for k, v in good["routes"].items() if k != "metrics"}),
            document(unknown="bearer"), document(market={"token": "private"}),
            document(market="Bearer"), document(market=True), document(market=None),
            document(market=1), document(metrics="public"),
            document(**{"dex-history": "public"}), document(**{"dex-live": "public"}),
        ]
        for value in cases:
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.parse(value)

    def test_strict_json_and_policy_bounds(self):
        valid = serialize(document())
        for raw in (
            b"", b"\xff", b"{}", b"[]", valid + b"{}",
            valid.replace(b'"schema_version": 1', b'"schema_version": 1.0'),
            valid.replace(b'"schema_version": 1', b'"schema_version": NaN'),
            valid.replace(b'"schema_version": 1', b'"schema_version": 1, "schema_version": 1'),
            valid.replace(b'"market": "bearer"', b'"market": "bearer", "market": "public"'),
            valid + b" " * policy.MAX_POLICY_BYTES,
        ):
            with self.subTest(raw=raw[:80]), self.assertRaises(ValueError):
                policy.parse_policy(raw, sha(raw))

    def test_policy_digest_exact_bytes_and_canonical_hex(self):
        raw = serialize(document())
        for selected in ("0"*64, sha(raw).upper(), None, "", "a"*63):
            with self.subTest(selected=selected), self.assertRaises(ValueError):
                policy.parse_policy(raw, selected)
        with self.assertRaises(ValueError):
            policy.parse_policy(raw + b" ", sha(raw))


class ReviewTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.log = self.root / "audit.jsonl"
        self.manifest = self.root / "policy.json"
        self.manifest.write_bytes(serialize(document()))

    def evaluate(self, rows, **modes):
        self.log.write_bytes(encode(rows))
        self.manifest.write_bytes(serialize(document(**modes)))
        return self.selected()

    def selected(self, **overrides):
        args = dict(path=self.log, expected=sha(self.log.read_bytes()),
                    policy_path=self.manifest, policy_sha=sha(self.manifest.read_bytes()))
        args.update(overrides)
        return policy.review(**args)

    def test_bearer_denials_and_authorized_errors_are_not_discrepancies(self):
        rows = [
            access(status=400), access(status=401), access(status=503),
            access(actor="denied", authorized=False, status=401),
            access("metrics", "metrics-shared", True, 200),
            access("metrics", "denied", False, 401),
            access("dex-history", "dex-history-shared", True, 404),
            access("dex-live", "dex-live-shared", True, 101),
            opened(), closed(),
        ]
        result = self.evaluate(rows, **{"dex-history": "bearer", "dex-live": "bearer"})
        self.assertEqual(result["policy_discrepancies"],
                         {"access_records": 0, "session_records": 0, "total_records": 0})
        market = result["expected_route_observations"]["market"]
        self.assertEqual(market["by_actor"], {"anonymous": 0, "market-shared": 3, "denied": 1})
        self.assertEqual(market["outcomes"]["matches_expected_mode"], 4)
        self.assertEqual(result["routes"]["market"]["statuses"], {"400": 1, "401": 2, "503": 1})
        self.assertEqual(result["record_count"], len(rows))
        self.assertEqual(result["audit_sha256"], sha(self.log.read_bytes()))
        self.assertEqual(result["policy_manifest_sha256"], sha(self.manifest.read_bytes()))
        self.assertTrue(result["expected_access_policy_comparison_performed"])
        for key in ("runtime_access_policy_verified", "audit_completeness_verified",
                    "request_session_correlation_verified", "independently_attested",
                    "deployment_authorized"):
            self.assertIs(result[key], False)

    def test_public_market_discrepancies_preserve_all_records(self):
        rows = [access(actor="anonymous"), access(), access(actor="denied", authorized=False, status=401),
                opened(actor="anonymous"), closed(actor="anonymous"),
                opened(SECOND), closed(SECOND)]
        result = self.evaluate(rows, market="public")
        market = result["expected_route_observations"]["market"]
        self.assertEqual(market["outcomes"], {
            "matches_expected_mode": 1, "unexpected_absent_route": 0,
            "unexpected_anonymous": 0, "unexpected_shared_actor": 1, "unexpected_denial": 1})
        self.assertEqual(market["discrepant_records"], 2)
        for action in policy.SESSION_ACTIONS:
            session = result["expected_market_session_observations"][action]
            self.assertEqual(session["outcomes"], {"matches_expected_mode": 1,
                             "unexpected_absent_route": 0, "unexpected_actor": 1})
            self.assertEqual(session["by_actor"], {"anonymous": 1, "market-shared": 1})
        self.assertEqual(result["policy_discrepancies"],
                         {"access_records": 2, "session_records": 2, "total_records": 4})

    def test_bearer_anonymous_observations_reported_per_route(self):
        rows = [access(route, "anonymous", True, 200) for route in common.ROUTES]
        rows += [opened(actor="anonymous"), closed(actor="anonymous")]
        result = self.evaluate(rows, **{"dex-history": "bearer", "dex-live": "bearer"})
        for route in common.ROUTES:
            self.assertEqual(result["expected_route_observations"][route]["outcomes"]
                             ["unexpected_anonymous"], 1)
        self.assertEqual(result["policy_discrepancies"],
                         {"access_records": 4, "session_records": 2, "total_records": 6})

    def test_absent_routes_include_denials_without_double_counting(self):
        rows = []
        for route, shared in common.ROUTES.items():
            rows += [access(route, shared, True, 200), access(route, "anonymous", True, 200),
                     access(route, "denied", False, 401)]
        rows += [opened(), closed()]
        result = self.evaluate(rows, **{route: "absent" for route in common.ROUTES})
        for route in common.ROUTES:
            section = result["expected_route_observations"][route]
            self.assertEqual(section["discrepant_records"], 3)
            self.assertEqual(section["outcomes"]["unexpected_absent_route"], 3)
            self.assertEqual(sum(section["outcomes"].values()), 3)
        self.assertEqual(result["policy_discrepancies"],
                         {"access_records": 12, "session_records": 2, "total_records": 14})

    def test_no_records_for_expected_routes_is_not_proof_of_configuration(self):
        result = self.evaluate([access()], **{"dex-history": "bearer", "dex-live": "bearer"})
        for route in ("metrics", "dex-history", "dex-live"):
            entry = result["expected_route_observations"][route]
            self.assertEqual(entry["access_records"], 0)
            self.assertEqual(entry["discrepant_records"], 0)
        self.assertFalse(result["runtime_access_policy_verified"])
        self.assertFalse(result["audit_completeness_verified"])

    def test_open_without_close_and_interleaved_access_counts(self):
        rows = [opened(), access(), opened(SECOND, "anonymous", True),
                closed(SECOND, "anonymous", True)]
        result = self.evaluate(rows)
        self.assertEqual(result["sessions"]["without_recorded_close"], 1)
        self.assertEqual(result["expected_market_session_observations"]
                         ["gateway_session_open"]["records"], 2)
        self.assertEqual(result["expected_market_session_observations"]
                         ["gateway_session_close"]["records"], 1)
        self.assertEqual(result["policy_discrepancies"]["session_records"], 2)
        self.assertNotIn(FIRST, json.dumps(result))
        self.assertNotIn(SECOND, json.dumps(result))

    def test_structural_errors_not_downgraded_to_policy_discrepancies(self):
        cases = [
            [closed()], [opened(), opened()], [opened(), closed(actor="anonymous")],
            [access("metrics", "market-shared", True, 200)],
            [access(actor="denied", authorized=False, status=403)],
            [access(actor="anonymous", authorized=False, status=401)],
            [access(route="unknown")], [access(status=True)],
        ]
        for rows in cases:
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                self.evaluate(rows, market="absent")

    def test_base_review_unchanged_and_selected_result_deterministic(self):
        rows = [access(), opened(), closed(), access("metrics", "denied", False, 401)]
        result = self.evaluate(rows)
        base = common.review(self.log, sha(self.log.read_bytes()))
        self.assertEqual({key: result[key] for key in base if key != "kind"},
                         {key: base[key] for key in base if key != "kind"})
        self.assertEqual(result, self.selected())
        self.assertEqual(base["kind"], "gateway_audit_review")

    def test_relocation_and_independently_selected_policy_changes(self):
        original = self.evaluate([access()])
        other = self.root / "other"
        other.mkdir()
        log, manifest = other / "log", other / "manifest"
        log.write_bytes(self.log.read_bytes())
        manifest.write_bytes(self.manifest.read_bytes())
        self.assertEqual(original, self.selected(path=log, policy_path=manifest))
        manifest.write_bytes(serialize(document(market="public")))
        with self.assertRaises(ValueError):
            self.selected(path=log, policy_path=manifest)
        changed = self.selected(path=log, policy_path=manifest,
                                policy_sha=sha(manifest.read_bytes()))
        self.assertEqual(changed["policy_discrepancies"]["total_records"], 1)
        self.assertEqual(changed["audit_sha256"], original["audit_sha256"])
        self.assertNotEqual(changed["policy_manifest_sha256"], original["policy_manifest_sha256"])

    def test_file_types_and_same_input_refused(self):
        self.evaluate([access()])
        with self.assertRaises(ValueError):
            self.selected(policy_path=self.log, policy_sha=sha(self.log.read_bytes()))
        for path, key in ((self.log, "path"), (self.manifest, "policy_path")):
            link = self.root / "alias"
            for make, error in (
                (lambda: link.symlink_to(path), OSError),
                (lambda: os.link(path, link), ValueError),
                (lambda: os.mkfifo(link), ValueError),
                (lambda: link.mkdir(), ValueError),
            ):
                with self.subTest(key=key, error=error):
                    make()
                    with self.assertRaises(error):
                        self.selected(**{key: link})
                    if link.is_dir() and not link.is_symlink():
                        link.rmdir()
                    else:
                        link.unlink()

    def test_immediate_parent_symlink_refused(self):
        self.evaluate([access()])
        other = self.root / "link"
        other.symlink_to(self.root, target_is_directory=True)
        for key, path in (("path", self.log), ("policy_path", self.manifest)):
            with self.assertRaises(OSError):
                self.selected(**{key: other / path.name})

    def test_bounds_and_strict_log_framing(self):
        rows = [access(), opened(), closed()]
        self.evaluate(rows)
        for module, key, value in ((policy, "MAX_POLICY_BYTES", 1),
                                   (common, "MAX_BYTES", 1),
                                   (common, "MAX_LINE_BYTES", 1),
                                   (common, "MAX_RECORDS", 2),
                                   (common, "MAX_SESSIONS", 0)):
            with self.subTest(key=key), patch.object(module, key, value), self.assertRaises(ValueError):
                self.selected()
        valid = encode(rows)
        for raw in (b"", valid[:-1], valid+b"\n", valid.replace(b"\n", b"\r\n"),
                    b"\xff\n", valid.replace(b'"authorized": true', b'"authorized": 1')):
            with self.subTest(raw=raw[:80]):
                self.log.write_bytes(raw)
                with self.assertRaises(ValueError):
                    self.selected()

    def test_both_descriptors_live_through_semantic_review_and_cleanup(self):
        self.evaluate([access()])
        original = policy.Accumulator.report
        descriptors = []
        original_init = policy.SelectedInput.__init__
        def track(instance, *args):
            original_init(instance, *args)
            descriptors.extend((instance.parent, instance.fd))
        def inspect(accumulator, digest):
            self.assertEqual(len(set(descriptors)), 4)
            for fd in descriptors:
                os.fstat(fd)
            return original(accumulator, digest)
        with patch.object(policy.SelectedInput, "__init__", track), \
                patch.object(policy.Accumulator, "report", inspect):
            self.selected()
        for fd in descriptors:
            with self.assertRaises(OSError):
                os.fstat(fd)

    def test_same_byte_policy_and_log_replacements_refused(self):
        self.evaluate([access()])
        original = policy.Accumulator.report
        for path in (self.manifest, self.log):
            with self.subTest(path=path):
                def replace(accumulator, digest):
                    result = original(accumulator, digest)
                    replacement = self.root / "replacement"
                    replacement.write_bytes(path.read_bytes())
                    os.replace(replacement, path)
                    return result
                with patch.object(policy.Accumulator, "report", replace), self.assertRaises(ValueError):
                    self.selected()

    def test_final_rehash_detects_changed_bytes_even_if_stat_coalesces(self):
        self.evaluate([access()])
        original = policy.Accumulator.report
        real_identity = policy.identity
        for path in (self.manifest, self.log):
            saved = path.read_bytes()
            def mutate(accumulator, digest):
                result = original(accumulator, digest)
                raw = path.read_bytes()
                path.write_bytes(bytes([raw[0] ^ 1]) + raw[1:])
                return result
            with self.subTest(path=path), patch.object(policy, "identity",
                    side_effect=lambda info: real_identity(info)[:5]), \
                    patch.object(policy.Accumulator, "report", mutate), self.assertRaises(ValueError):
                self.selected()
            path.write_bytes(saved)

    def test_cli_success_and_redacted_refusal(self):
        result = self.evaluate([access(), opened(), closed()])
        command = [sys.executable, "-B", str(SCRIPT), str(self.log),
                   "--sha256", sha(self.log.read_bytes()), "--policy", str(self.manifest),
                   "--policy-sha256", sha(self.manifest.read_bytes())]
        success = subprocess.run(command, capture_output=True, text=True, timeout=5)
        self.assertEqual(success.returncode, 0, success.stderr)
        self.assertEqual(json.loads(success.stdout), result)
        secret = "private-token-never-echo"
        self.manifest.write_bytes(serialize(dict(document(), token=secret)))
        command[-1] = sha(self.manifest.read_bytes())
        refused = subprocess.run(command, capture_output=True, text=True, timeout=5)
        self.assertEqual(refused.returncode, 1)
        self.assertEqual(refused.stdout, "")
        self.assertNotIn(secret, refused.stderr)
        self.assertNotIn(str(self.root), refused.stderr)
        self.assertIn("refused", refused.stderr)


if __name__ == "__main__":
    unittest.main()
