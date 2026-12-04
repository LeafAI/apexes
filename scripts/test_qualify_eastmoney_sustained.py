"""Deterministic baseline observation tests; no real market requests."""
import base64
import hashlib
import io
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from urllib.error import HTTPError, URLError

import eastmoney_observation_receipt as evidence
import probe_eastmoney_quotes as probe
import qualify_eastmoney_sustained as sustained

BASE = 1760000000


def body(scope, stamp, **fields):
    data = {"f43": 1001, "f44": 1010, "f45": 990, "f46": 1000,
            "f57": scope.split(".")[1], "f59": 2, "f60": 999, "f86": stamp}
    data.update(fields)
    return json.dumps({"rc": 0, "data": data}).encode("utf-8")


def http(status):
    return HTTPError("http://fixture.invalid", status, "fixture reason", {}, io.BytesIO(b""))


class Clock:
    def __init__(self):
        self.now = 0

    def monotonic(self):
        return self.now

    def wall(self):
        return BASE + self.now

    def sleep(self, interval):
        self.now += interval


def scenario(sequence=None, *, clock=None):
    """Inject independent response sequences for each scope.

    Integer values are source-time offsets; exceptions model transport errors.
    None produces a fresh source timestamp for the current attempt.
    """
    clock = clock or Clock()
    sequence = sequence or [None, None, None, None, None, None]
    counts = {scope: 0 for scope in probe.SCOPES}
    def fetch(scope):
        index = counts[scope]
        counts[scope] += 1
        clock.now += 1
        value = sequence[index]
        if isinstance(value, Exception):
            raise value
        if isinstance(value, bytes):
            return value
        stamp = clock.wall() if value is None else BASE + (0 if scope == probe.SCOPES[0] else 36) + value
        return body(scope, stamp)
    return sustained.collect(fetch, clock.sleep, clock.wall, clock.monotonic)


class BaselineTests(unittest.TestCase):
    def test_only_verified_fields_required(self):
        raw = body(probe.SCOPES[0], BASE)
        expected = set(probe.BASE_FIELDS.split(","))
        parsed = probe.parse(raw, probe.SCOPES[0], BASE, candidate_fields=False)
        self.assertEqual(set(parsed), expected)
        with self.assertRaises(ValueError):
            probe.parse(raw, probe.SCOPES[0], BASE)
        with patch.object(probe, "fetch", return_value=raw) as fetch:
            self.assertEqual(sustained.baseline_fetch(probe.SCOPES[0]), raw)
            fetch.assert_called_once_with(probe.SCOPES[0], candidate_fields=False)

    def test_retries_narrowly_classified_and_http_closed(self):
        for status in (408, 500, 502, 503, 504):
            error = http(status)
            self.assertEqual(sustained.classify(error), ("http", status))
            self.assertTrue(error.fp.closed)
        for error in (TimeoutError("fixture"), ConnectionResetError("fixture"),
                      URLError(TimeoutError("fixture"))):
            self.assertEqual(sustained.classify(error), ("transport", None))
        for error in (http(429), http(403), http(302), http(404),
                      URLError("TLS refusal"), OSError("unclassified")):
            with self.assertRaisesRegex(ValueError, "nonretryable"):
                sustained.classify(error)

    def test_baseline_validation_not_weakened(self):
        for raw in (body(probe.SCOPES[0], BASE, f59=True),
                    body(probe.SCOPES[0], BASE, f43=0),
                    body(probe.SCOPES[0], BASE, f57="000001"),
                    body(probe.SCOPES[0], BASE-61),
                    body(probe.SCOPES[0], BASE+6), b'{"rc":0,"rc":0}', b"\xff"):
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                probe.parse(raw, probe.SCOPES[0], BASE, candidate_fields=False)


class CollectionTests(unittest.TestCase):
    def test_full_healthy_sequence(self):
        raw = scenario()
        receipt = json.loads(raw)
        result = sustained.validate(receipt)
        self.assertEqual(len(receipt["records"]), 12)
        self.assertEqual(raw, sustained.canonical(receipt))
        for scope in result:
            self.assertEqual(scope["successful_responses"], 6)
            self.assertEqual(scope["advancing_observations"], 5)
            self.assertEqual(scope["transient_failures"], 0)
            self.assertEqual(scope["recovered_failure_sequences"], 0)
            self.assertEqual(scope["advances_after_failure"], 0)

    def test_transient_failure_then_fresh_observation(self):
        raw = scenario([1, http(502), 13, 13, TimeoutError("fixture"), 31])
        result = sustained.validate(json.loads(raw))
        for scope in result:
            self.assertEqual(scope["successful_responses"], 4)
            self.assertEqual(scope["advancing_observations"], 2)
            self.assertEqual(scope["duplicates"], 1)
            self.assertEqual(scope["transient_failures"], 2)
            self.assertEqual(scope["recovered_failure_sequences"], 2)
            self.assertEqual(scope["advances_after_failure"], 2)
        self.assertNotIn(b"fixture reason", raw)
        self.assertNotIn(b"fixture.invalid", raw)

    def test_initial_failure_not_counted_as_continuity_recovery(self):
        result = sustained.validate(json.loads(scenario([http(503), 7, 13, 19, 25, 31])))
        for scope in result:
            self.assertEqual(scope["recovered_failure_sequences"], 1)
            self.assertEqual(scope["advances_after_failure"], 0)

    def test_failure_followed_by_duplicate_then_advancement(self):
        result = sustained.validate(json.loads(scenario([1, http(502), 1, 19, 25, 31])))
        for scope in result:
            self.assertEqual(scope["duplicates"], 1)
            self.assertEqual(scope["advances_after_failure"], 1)

    def test_failure_and_timestamp_regression_refused(self):
        for sequence in (
            [1, 7, 13, 19, 25, http(502)],
            [http(502), http(502), http(502), 19, 25, 31],
            [1, 7, 13, 19, http(503), 19],
            [1, 7, 13, 1, 25, 31],
            [1, 1, 1, 1, 1, 1],
            [1, http(429), 13, 19, 25, 31],
            [1, b"invalid body", 13, 19, 25, 31],
        ):
            with self.subTest(sequence=sequence), self.assertRaises(ValueError):
                scenario(sequence)

    def test_conflicting_timestamp_even_after_failure_refused(self):
        scope = probe.SCOPES[0]
        with self.assertRaisesRegex(ValueError, "conflicting"):
            scenario([1, http(502), body(scope, BASE+1, f43=1002), 19, 25, 31])

    def test_clock_cadence_refused_before_next_request(self):
        clock = Clock()
        calls = []
        def fetch(scope):
            calls.append(scope)
            return body(scope, clock.wall())
        with self.assertRaisesRegex(ValueError, "cadence"):
            sustained.collect(fetch, lambda _: None, clock.wall, clock.monotonic)
        self.assertEqual(len(calls), 1)

    def test_wall_regression_during_collection(self):
        clock = Clock()
        calls = 0
        def wall():
            nonlocal calls
            calls += 1
            return BASE + (0 if calls == 1 else -1)
        with self.assertRaises(ValueError):
            sustained.collect(lambda scope: body(scope, BASE), clock.sleep, wall, clock.monotonic)


class ReviewTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.path = self.root / "receipt.json"
        self.raw = scenario()
        self.selected = evidence.retain(self.path, self.raw)
        self.value = json.loads(self.raw)

    def replace(self, raw):
        self.path.write_bytes(raw)
        return hashlib.sha256(raw).hexdigest()

    def test_review_exact_bytes_and_relocation_no_network(self):
        copy = self.root / "copy.json"
        shutil.copyfile(self.path, copy)
        with patch.object(sustained, "collect") as collect, patch.object(probe, "fetch") as fetch:
            result = sustained.review(self.path, self.selected)
            self.assertEqual(result, sustained.review(copy, self.selected))
            collect.assert_not_called()
            fetch.assert_not_called()
        self.assertIs(result["original_success_body_bytes_verified"], True)
        self.assertIs(result["recorded_attempt_contract_verified"], True)
        for key in ("live_source_authenticated", "market_event_qualified",
                    "reconnect_qualified", "deployment_authorized"):
            self.assertIs(result[key], False)

    def test_digest_and_noncanonical_bytes(self):
        for wrong in ("0"*64, self.selected.upper(), "", None):
            with self.assertRaises(ValueError):
                sustained.review(self.path, wrong)
        for raw in (self.raw + b" ", b"{}", b'{"schema_version":1,"schema_version":1}'):
            with self.assertRaises(ValueError):
                sustained.review(self.path, self.replace(raw))

    def test_envelope_claims_and_policy_refused(self):
        for field, value in (("market_event_qualified", True), ("reconnect_qualified", 0),
                             ("attempts_per_scope", 5), ("schema_version", True),
                             ("fields", probe.FIELDS), ("max_consecutive_retries", 3),
                             ("min_interval_seconds", 4), ("extra", True)):
            changed = dict(self.value, **{field: value})
            with self.subTest(field=field), self.assertRaises(ValueError):
                sustained.review(self.path, self.replace(sustained.canonical(changed)))

    def test_attempt_order_and_clocks_refused(self):
        for index, field, value in (
            (0, "sample", True), (1, "scope", probe.SCOPES[1]),
            (1, "started_monotonic_seconds", 5),
            (6, "started_monotonic_seconds", 35),
            (1, "ended_monotonic_seconds", 5),
            (1, "received_unix_seconds", BASE-1),
            (1, "received_unix_seconds", True),
            (0, "body_sha256", "0"*64),
        ):
            changed = json.loads(self.raw)
            changed["records"][index][field] = value
            with self.subTest(field=field, index=index), self.assertRaises(ValueError):
                sustained.review(self.path, self.replace(sustained.canonical(changed)))
        changed = dict(self.value, records=self.value["records"][:-1])
        with self.assertRaises(ValueError):
            sustained.review(self.path, self.replace(sustained.canonical(changed)))

    def test_recomputed_body_digest_not_enough(self):
        raw = body(probe.SCOPES[0], BASE+7, f57="000001")
        self.value["records"][1].update(body_base64=base64.b64encode(raw).decode(),
                                       body_sha256=hashlib.sha256(raw).hexdigest())
        selected = self.replace(sustained.canonical(self.value))
        with self.assertRaises(ValueError):
            sustained.review(self.path, selected)

    def test_reselected_failure_classification_refused(self):
        for kind, status in (("http", 429), ("http", True), ("transport", 502), ("other", None)):
            changed = json.loads(scenario([1, http(502), 13, 19, 25, 31]))
            changed["records"][1].update(failure_kind=kind, http_status=status)
            with self.assertRaises(ValueError):
                sustained.review(self.path, self.replace(sustained.canonical(changed)))

    def test_symlink_and_missing_file_refused(self):
        link = self.root / "alias"
        link.symlink_to(self.path)
        for path in (link, self.root / "missing"):
            with self.assertRaises(OSError):
                sustained.review(path, self.selected)

    def test_existing_output_no_fetch_and_failed_collection_no_receipt(self):
        with patch.object(sustained, "collect") as collect:
            with self.assertRaises(ValueError):
                sustained.qualify(self.path)
            collect.assert_not_called()
            target = self.root / "new.json"
            collect.side_effect = ValueError("fixture")
            with self.assertRaises(ValueError):
                sustained.qualify(target)
            self.assertFalse(target.exists())

    def test_cli_success_and_failure(self):
        for digest, code in ((self.selected, 0), ("0"*64, 1)):
            result = subprocess.run([sys.executable, sustained.__file__, "verify", str(self.path),
                                     "--sha256", digest], capture_output=True, text=True, timeout=5)
            self.assertEqual(result.returncode, code, result.stderr)
            if code == 0:
                self.assertEqual(json.loads(result.stdout), sustained.review(self.path, digest))
            else:
                self.assertEqual(result.stdout, "")
                self.assertIn("refused", result.stderr)


if __name__ == "__main__":
    unittest.main()
