"""Offline gateway audit review tests; only synthetic local fixtures."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import review_gateway_audit as review

TS = "2026-12-04T01:02:03.123456789+00:00"
FIRST = "e315bb95-f3f9-40f3-972b-0a0da8d45738"
SECOND = "b03340f1-45b3-4cc3-bb8d-d1a3f44a46da"
SCRIPT = Path(__file__).with_name("review_gateway_audit.py")


def record(action, actor, detail):
    return dict(ts=TS, actor=actor, action=action, detail=detail)


def access(route="market", actor="market-shared", authorized=True, status=101):
    return record("gateway_access", actor,
                  dict(route=route, authorized=authorized, status=status))


def opened(identifier=FIRST, actor="market-shared", replay=False):
    return record("gateway_session_open", actor,
                  dict(route="market", session_id=identifier, replay_requested=replay))


def closed(identifier=FIRST, actor="market-shared", replay=False, reason="peer_close"):
    row = opened(identifier, actor, replay)
    row["action"] = "gateway_session_close"
    row["detail"]["reason"] = reason
    return row


def encode(rows):
    return b"".join((json.dumps(row) + "\n").encode() for row in rows)


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


class AuditTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.path = self.root / "audit.jsonl"

    def write(self, rows):
        raw = encode(rows)
        self.path.write_bytes(raw)
        return digest(raw)

    def check(self, rows):
        return review.review(self.path, self.write(rows))

    def refuse(self, rows):
        with self.assertRaises(ValueError):
            self.check(rows)

    def test_valid_interleaved_sessions_and_route_counts(self):
        rows = [
            access("metrics", "metrics-shared", True, 200),
            access("dex-history", "dex-history-shared", True, 200),
            access("dex-live", "dex-live-shared", True, 101),
            access("market", "denied", False, 401),
            access(),
            opened(),
            access(actor="anonymous"),
            opened(SECOND, "anonymous", True),
            closed(SECOND, "anonymous", True, "replay_unavailable"),
            closed(),
            access(status=400),
        ]
        result = self.check(rows)
        self.assertEqual(result["audit_sha256"], digest(encode(rows)))
        self.assertEqual(result["record_count"], len(rows))
        self.assertEqual(result["routes"]["market"], {
            "authorized": 3, "denied": 1, "statuses": {"101": 2, "400": 1, "401": 1}
        })
        for route in ("metrics", "dex-history", "dex-live"):
            self.assertEqual(result["routes"][route]["authorized"], 1)
        sessions = result["sessions"]
        self.assertEqual(sessions["opened"], 2)
        self.assertEqual(sessions["closed"], 2)
        self.assertEqual(sessions["without_recorded_close"], 0)
        self.assertEqual(sessions["replay_requested"], 1)
        self.assertEqual(sessions["close_reasons"]["peer_close"], 1)
        self.assertEqual(sessions["close_reasons"]["replay_unavailable"], 1)
        for actor in ("anonymous", "market-shared"):
            self.assertEqual(sessions["by_actor"][actor], {
                "upgrade_observations": 1, "open_observations": 1,
                "without_recorded_close": 0, "upgrade_minus_open": 0,
            })
        self.assertNotIn(FIRST, json.dumps(result))
        self.assertNotIn(SECOND, json.dumps(result))
        for field in ("selected_bytes_verified", "record_schema_verified"):
            self.assertIs(result[field], True)
        for field in ("request_session_correlation_verified", "audit_completeness_verified",
                      "independently_attested", "deployment_authorized"):
            self.assertIs(result[field], False)

    def test_open_without_close_is_observation_not_clean_shutdown(self):
        report = self.check([access(), opened(), access(actor="anonymous")])
        sessions = report["sessions"]
        self.assertEqual(sessions["without_recorded_close"], 1)
        self.assertEqual(sessions["by_actor"]["anonymous"]["upgrade_minus_open"], 1)
        self.assertEqual(sessions["by_actor"]["market-shared"]["without_recorded_close"], 1)
        self.assertEqual(sessions["closed"], 0)

    def test_order_of_upgrade_and_open_not_assumed(self):
        report = self.check([opened(), closed(), access()])
        self.assertEqual(report["sessions"]["by_actor"]["market-shared"]["upgrade_minus_open"], 0)
        self.assertFalse(report["request_session_correlation_verified"])
        report = self.check([opened()])
        self.assertEqual(report["sessions"]["by_actor"]["market-shared"]["upgrade_minus_open"], -1)

    def test_access_only_and_zero_routes(self):
        report = self.check([access("metrics", "denied", False, 401)])
        self.assertEqual(report["routes"]["market"]["authorized"], 0)
        self.assertEqual(report["sessions"]["opened"], 0)

    def test_every_known_close_reason(self):
        for reason in review.REASONS:
            with self.subTest(reason=reason):
                report = self.check([opened(), closed(reason=reason)])
                self.assertEqual(report["sessions"]["close_reasons"][reason], 1)

    def test_lifecycle_inconsistencies(self):
        cases = [
            [closed()],
            [opened(), opened()],
            [opened(), closed(), closed()],
            [opened(), closed(), opened()],
            [opened(), closed(actor="anonymous")],
            [opened(), closed(replay=True)],
            [opened(), closed(identifier=SECOND)],
            [opened(), closed(reason="unexpected")],
        ]
        for rows in cases:
            with self.subTest(rows=rows):
                self.refuse(rows)

    def test_invalid_access_schema(self):
        cases = [
            access(actor="anonymous", authorized=False, status=401),
            access(actor="denied", authorized=True),
            access(actor="denied", authorized=False, status=403),
            access(route="metrics"),
            access(route="unknown"),
            access(status=True),
            access(status=600),
            access(status=99),
            access(authorized=1),
            access(route=[]),
        ]
        extra = access()
        extra["detail"]["query"] = "must-not-be-reported"
        cases.append(extra)
        for row in cases:
            with self.subTest(row=row):
                self.refuse([row])

    def test_invalid_session_schema(self):
        cases = [
            opened(identifier=FIRST.upper()),
            opened(identifier="00000000-0000-0000-0000-000000000000"),
            opened(identifier="not-a-uuid"),
            opened(identifier=True),
            opened(actor="metrics-shared"),
            opened(replay=1),
        ]
        wrong_route = opened()
        wrong_route["detail"]["route"] = "dex-live"
        cases.append(wrong_route)
        extra = opened()
        extra["detail"]["reason"] = "peer_close"
        cases.append(extra)
        for row in cases:
            with self.subTest(row=row):
                self.refuse([row])

    def test_timestamps_validate_without_monotonic_assumption(self):
        first, second = opened(), closed()
        first["ts"] = "2026-12-04T03:00:00Z"
        second["ts"] = "2026-12-04T01:00:00+00:00"
        self.assertEqual(self.check([first, second])["sessions"]["closed"], 1)
        for value in ("2026-02-30T01:00:00Z", "2026-12-04", "2026-12-04T01:00:00",
                      "2026-12-04T24:00:00Z", "2026-12-04T24:00:00.0Z",
                      "2026-12-04T01:60:00Z", "2026-12-04T01:00:60Z",
                      "2026-12-04T01:00:00+25:00", "2026-12-04T01:00:00+00:60", 1):
            row = access()
            row["ts"] = value
            with self.subTest(value=value):
                self.refuse([row])

    def test_top_level_schema_and_other_audit_sources(self):
        for field in ("ts", "actor", "action", "detail"):
            row = access()
            del row[field]
            self.refuse([row])
        for row in (dict(access(), extra=1), record("command", "operator", {}),
                    dict(access(), detail=[]), dict(access(), actor=True)):
            self.refuse([row])

    def test_noncanonical_or_truncated_json_lines(self):
        valid = encode([access()])
        cases = [
            b"", b"\n", valid[:-1], valid + b"\n", b"\xff\n",
            valid.replace(b"\n", b"\r\n"), b"[]\n",
            valid.replace(b'"status": 101', b'"status": NaN'),
            valid.replace(b'"status": 101', b'"status": 101.0'),
            valid.replace(b'"status": 101', b'"status": 101, "status": 101'),
        ]
        for raw in cases:
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                self.path.write_bytes(raw)
                review.review(self.path, digest(raw))

    def test_selected_bytes_and_relocation(self):
        expected = self.write([access()])
        result = review.review(self.path, expected)
        moved = self.root / "copy.jsonl"
        moved.write_bytes(self.path.read_bytes())
        self.assertEqual(result, review.review(moved, expected))
        for invalid in ("0"*64, expected.upper(), "", None):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                review.review(self.path, invalid)
        self.path.write_bytes(self.path.read_bytes().replace(b": ", b":"))
        with self.assertRaisesRegex(ValueError, "digest"):
            review.review(self.path, expected)

    def test_symlink_hardlink_and_fifo_refused(self):
        expected = self.write([access()])
        alias = self.root / "alias"
        alias.symlink_to(self.path)
        with self.assertRaises(OSError):
            review.review(alias, expected)
        alias.unlink()
        os.link(self.path, alias)
        with self.assertRaises(ValueError):
            review.review(self.path, expected)
        alias.unlink()
        os.mkfifo(alias)
        with self.assertRaises(ValueError):
            review.review(alias, expected)

    def test_identity_replacement_during_review(self):
        expected = self.write([access()])
        original = review.Stream.finish
        path = self.path
        def replace(stream, digest_value):
            result = original(stream, digest_value)
            raw = path.read_bytes()
            path.rename(path.with_suffix(".old"))
            path.write_bytes(raw)
            return result
        with patch.object(review.Stream, "finish", replace), self.assertRaises(ValueError):
            review.review(path, expected)

    def test_bounds(self):
        raw = encode([access(), opened(), closed()])
        self.path.write_bytes(raw)
        for key, value in (("MAX_BYTES", len(raw)-1), ("MAX_LINE_BYTES", 10),
                           ("MAX_RECORDS", 2), ("MAX_SESSIONS", 0)):
            with self.subTest(key=key), patch.object(review, key, value), self.assertRaises(ValueError):
                review.review(self.path, digest(raw))

    def test_stream_chunk_boundaries(self):
        raw = encode([access(), opened(), closed()])
        for step in (1, 7, 64, len(raw)):
            stream = review.Stream()
            for offset in range(0, len(raw), step):
                stream.consume(raw[offset:offset+step])
            self.assertEqual(stream.finish(digest(raw))["sessions"]["closed"], 1)

    def test_cli_redacts_invalid_input(self):
        row = access()
        row["actor"] = "sensitive-fixture-marker"
        expected = self.write([row])
        result = subprocess.run([sys.executable, str(SCRIPT), str(self.path),
                                 "--sha256", expected], capture_output=True, text=True, timeout=5)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stdout, "")
        self.assertNotIn(row["actor"], result.stderr)
        self.assertIn("refused", result.stderr)
        expected = self.write([access()])
        result = subprocess.run([sys.executable, str(SCRIPT), str(self.path),
                                 "--sha256", expected], capture_output=True, text=True, timeout=5)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout), review.review(self.path, expected))


if __name__ == "__main__":
    unittest.main()
