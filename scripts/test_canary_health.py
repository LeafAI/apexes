import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import canary_health
import canary_release
from canary_release import Journal

A = {"commit": "a" * 40, "artifact_sha256": "a" * 64, "config_sha256": "b" * 64}
B = {"commit": "b" * 40, "artifact_sha256": "c" * 64, "config_sha256": "d" * 64}
HEALTHY = {"status": "ok", "managed": True, "ready": True, "halted": False,
           "health_state": "Running", "reconciled": True, "feed_fresh": True}


class FakeClock:
    def __init__(self):
        self.elapsed = 0.0

    def monotonic(self):
        return self.elapsed

    def sleep(self, seconds):
        self.elapsed += seconds

    def time(self):
        return 1_800_000_000 + int(self.elapsed)


class CanaryHealthTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        root = Path(self.temp.name)
        self.database = root / "policy.db"
        self.journal = Journal(self.database, A)
        self.journal.apply("stage", {"kind": "stage", "generation": 0, "actor": "operator",
                                      "release": B, "basis_points": 250}, 1_800_000_000)
        self.token = root / "token"
        self.token.write_text("0123456789abcdef0123456789abcdef")
        self.token.chmod(0o600)
        self.clock = FakeClock()

    def collect(self, **overrides):
        args = dict(database=self.database, genesis=A, candidate=B, generation=1,
                    url="http://127.0.0.1:9000/canary/healthz", token_file=self.token,
                    duration=30, interval=0.25, shadow_only=True)
        args.update(overrides)
        with patch.object(canary_health.time, "monotonic", self.clock.monotonic), \
             patch.object(canary_health.time, "time", self.clock.time), \
             patch.object(canary_health.time, "sleep", self.clock.sleep), \
             patch.object(canary_health, "sample", return_value=(True, HEALTHY, 20)):
            return canary_health.collect(**args)

    def test_collects_bounded_receipt_from_authenticated_health_samples(self):
        receipt = self.collect()
        self.assertEqual(receipt["release_id"], canary_health.identity(B))
        self.assertEqual(receipt["generation"], 1)
        self.assertGreaterEqual(receipt["samples"], 100)
        self.assertEqual(receipt["errors"], 0)
        self.assertEqual(receipt["p99_ms"], 20)
        self.assertTrue(receipt["feed_fresh"])
        self.assertTrue(receipt["reconciled"])
        self.assertTrue(receipt["shadow_only"])
        self.assertEqual(receipt["transport"], {
            "scheme": "http", "hostname": "127.0.0.1", "port": 9000,
        })
        self.assertTrue(canary_release.health(
            receipt, B, 1, receipt["end"], receipt["start"]))

    def test_health_gate_validates_and_binds_transport_identity(self):
        receipt = {
            "release_id": canary_health.identity(B), "generation": 1,
            "start": 1_800_000_000, "end": 1_800_000_030,
            "samples": 121, "errors": 0, "p99_ms": 20,
            "feed_fresh": True, "reconciled": True, "shadow_only": True,
            "transport": {
                "scheme": "https", "hostname": "engine.internal", "port": 9443,
                "ca_sha256": "a" * 64,
                "client_certificate_sha256": "b" * 64,
                "tls_min_version": "1.2",
            },
        }
        self.assertTrue(canary_release.health(
            receipt, B, 1, 1_800_000_030, 1_800_000_000))
        for mutate in (
            lambda value: value["transport"].update(ca_sha256="z" * 64),
            lambda value: value["transport"].update(tls_min_version="1.0"),
            lambda value: value["transport"].update(port=True),
            lambda value: value["transport"].update(extra=True),
        ):
            changed = __import__("copy").deepcopy(receipt)
            mutate(changed)
            with self.subTest(changed=changed), self.assertRaises(ValueError):
                canary_release.health(changed, B, 1, 1_800_000_030, 1_800_000_000)
        local_http = __import__("copy").deepcopy(receipt)
        local_http["transport"] = {
            "scheme": "http", "hostname": "example.com", "port": 9000,
        }
        with self.assertRaisesRegex(ValueError, "loopback"):
            canary_release.health(local_http, B, 1, 1_800_000_030, 1_800_000_000)

    def test_not_ready_observation_fails_health_gate(self):
        unhealthy = dict(HEALTHY, status="not_ready", ready=False, feed_fresh=False)
        with patch.object(canary_health, "sample", return_value=(False, unhealthy, 25)):
            with patch.object(canary_health.time, "monotonic", self.clock.monotonic), \
                 patch.object(canary_health.time, "time", self.clock.time), \
                 patch.object(canary_health.time, "sleep", self.clock.sleep):
                receipt = canary_health.collect(self.database, A, B, 1,
                    "http://127.0.0.1:9000/canary/healthz", self.token, 30, 0.25, True)
        self.assertEqual(receipt["errors"], receipt["samples"])
        self.assertFalse(receipt["feed_fresh"])
        self.assertFalse(receipt["reconciled"])

    def test_rejects_missing_shadow_attestation_and_nonloopback_http(self):
        with self.assertRaises(ValueError):
            self.collect(shadow_only=False)
        for url in ("http://example.com/canary/healthz", "http://127.0.0.1:9000/healthz",
                    "http://user:pass@127.0.0.1:9000/canary/healthz",
                    "http://127.0.0.1:9000/canary/healthz?token=secret"):
            with self.subTest(url=url), self.assertRaises(ValueError):
                self.collect(url=url)

    def test_rejects_generation_or_candidate_mismatch(self):
        with self.assertRaises(ValueError):
            self.collect(generation=0)
        with self.assertRaises(ValueError):
            self.collect(candidate=A)

    def test_rejects_short_duration_and_too_sparse_schedule(self):
        with self.assertRaises(ValueError):
            self.collect(duration=29)
        with self.assertRaises(ValueError):
            self.collect(interval=10)

    def test_token_file_must_be_private_regular_and_single_link(self):
        self.token.chmod(0o644)
        with self.assertRaises(ValueError):
            canary_health.read_token(self.token)
        self.token.chmod(0o600)
        alias = self.token.with_name("alias")
        os.link(self.token, alias)
        with self.assertRaises(ValueError):
            canary_health.read_token(self.token)
        alias.unlink()
        symlink = self.token.with_name("symlink")
        symlink.symlink_to(self.token)
        with self.assertRaises(OSError):
            canary_health.read_token(symlink)

    def test_rejects_authentication_failure_without_creating_receipt(self):
        import urllib.error
        error = urllib.error.HTTPError("http://127.0.0.1", 401, "unauthorized", {}, None)
        with patch.object(canary_health.urllib.request, "build_opener") as build:
            build.return_value.open.side_effect = error
            with self.assertRaises(PermissionError):
                canary_health.sample("http://127.0.0.1:9000/canary/healthz", "x" * 32, 0.01)

    def test_sample_requires_json_and_exact_managed_ready_shape(self):
        from email.message import Message
        class Response:
            status = 200
            def __init__(self, body, content_type="application/json"):
                self.body = body
                self.headers = Message()
                self.headers["Content-Type"] = content_type
            def __enter__(self): return self
            def __exit__(self, *_): return False
            def read(self, size): return self.body[:size]
        class Opener:
            def __init__(self, response): self.response = response
            def open(self, *_args, **_kwargs): return self.response
        with patch.object(canary_health.urllib.request, "build_opener",
                          return_value=Opener(Response(b'{"status":"ok","managed":true,"ready":true,"halted":false,"health_state":"Running","reconciled":true,"feed_fresh":true}'))):
            healthy, observation, _ = canary_health.sample(
                "http://127.0.0.1:9000/canary/healthz", "x" * 32, 1)
        self.assertTrue(healthy)
        self.assertEqual(observation["health_state"], "Running")
        with patch.object(canary_health.urllib.request, "build_opener",
                          return_value=Opener(Response(b'{"status":"ok"}', "text/plain"))):
            healthy, observation, _ = canary_health.sample(
                "http://127.0.0.1:9000/canary/healthz", "x" * 32, 1)
        self.assertFalse(healthy)
        self.assertIsNone(observation)

    def test_sample_rejects_duplicate_fields_and_oversized_payload(self):
        from email.message import Message
        class Response:
            status = 200
            def __init__(self, body):
                self.body = body
                self.headers = Message()
                self.headers["Content-Type"] = "application/json"
            def __enter__(self): return self
            def __exit__(self, *_): return False
            def read(self, size): return self.body[:size]
        class Opener:
            def __init__(self, response): self.response = response
            def open(self, *_args, **_kwargs): return self.response
        for body in (b'{"status":"ok","status":"not_ready"}', b" " * 16_385):
            with self.subTest(size=len(body)), patch.object(
                    canary_health.urllib.request, "build_opener",
                    return_value=Opener(Response(body))):
                healthy, observation, _ = canary_health.sample(
                    "http://127.0.0.1:9000/canary/healthz", "x" * 32, 1)
                self.assertFalse(healthy)
                self.assertIsNone(observation)

    def test_sample_refuses_redirect_instead_of_forwarding_bearer(self):
        import urllib.error
        redirect = urllib.error.HTTPError("http://127.0.0.1", 302, "redirect", {}, None)
        with patch.object(canary_health.urllib.request, "build_opener") as build:
            build.return_value.open.side_effect = redirect
            healthy, observation, _ = canary_health.sample(
                "http://127.0.0.1:9000/canary/healthz", "x" * 32, 1)
        self.assertFalse(healthy)
        self.assertIsNone(observation)

    def test_policy_change_during_sampling_invalidates_receipt(self):
        def change_policy(*_args, **_kwargs):
            self.journal.apply("abort", {"kind": "rollback", "generation": 1,
                "actor": "operator", "reviewer": "reviewer", "target": A}, 1_800_000_001)
            return True, HEALTHY, 20
        with patch.object(canary_health, "sample", side_effect=change_policy),              patch.object(canary_health.time, "monotonic", self.clock.monotonic),              patch.object(canary_health.time, "time", self.clock.time),              patch.object(canary_health.time, "sleep", self.clock.sleep):
            with self.assertRaises(ValueError):
                canary_health.collect(self.database, A, B, 1,
                    "http://127.0.0.1:9000/canary/healthz", self.token, 30, 0.25, True)

    def test_percentile_uses_nearest_rank(self):
        self.assertEqual(canary_health.percentile_99(list(range(1, 101))), 99)
        self.assertEqual(canary_health.percentile_99([]), 60_001)


if __name__ == "__main__":
    unittest.main()
