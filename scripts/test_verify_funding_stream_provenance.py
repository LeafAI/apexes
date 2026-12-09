"""Adversarial tests for contemporaneous funding provenance verification."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

import verify_funding_stream_provenance as verifier


class FundingStreamProvenanceTests(unittest.TestCase):
    def copy_fixture(self, temp):
        dest = Path(temp) / "fixture"
        shutil.copytree(verifier.DEFAULT_FIXTURE, dest)
        return dest

    def test_retained_contemporaneous_fixture_verifies(self):
        result = verifier.verify_fixture(verifier.DEFAULT_FIXTURE)
        self.assertEqual(result["schema_version"], 1)
        self.assertEqual(result["kind"], "contemporaneous_funding_provenance_review")
        self.assertEqual(result["aligned_settlement_boundary_ms"], 1796832000000)
        self.assertFalse(result["historical_publication_timestamp_verified"])
        self.assertFalse(result["source_signature_verified"])
        self.assertFalse(result["production_qualified"])

    def test_refuses_tampered_bytes_and_extra_files(self):
        with tempfile.TemporaryDirectory() as temp:
            dest = self.copy_fixture(temp)
            target = dest / "binance_premium_index.json"
            target.write_bytes(target.read_bytes() + b" ")
            with self.assertRaisesRegex(ValueError, "byte_count mismatch"):
                verifier.verify_fixture(dest)

        with tempfile.TemporaryDirectory() as temp:
            dest = self.copy_fixture(temp)
            (dest / "extra.json").write_text("{}", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "unexpected or missing fixture files"):
                verifier.verify_fixture(dest)

    def test_refuses_symlink_and_hardlink_fixtures(self):
        with tempfile.TemporaryDirectory() as temp:
            dest = self.copy_fixture(temp)
            target = dest / "binance_premium_index.json"
            raw = target.read_bytes()
            outside = Path(temp) / "outside.json"
            outside.write_bytes(raw)
            target.unlink()
            target.symlink_to(outside)
            with self.assertRaises(OSError):
                verifier.verify_fixture(dest)

        with tempfile.TemporaryDirectory() as temp:
            dest = self.copy_fixture(temp)
            target = dest / "okx_funding_rate.json"
            os.link(target, Path(temp) / "hardlink.json")
            with self.assertRaisesRegex(ValueError, "singly-linked"):
                verifier.verify_fixture(dest)

    def test_refuses_duplicate_json_keys_and_noncausal_boundary(self):
        with tempfile.TemporaryDirectory() as temp:
            dest = self.copy_fixture(temp)
            target = dest / "binance_premium_index.json"
            dup = b'{"symbol":"BTCUSDT","symbol":"BTCUSDT"}'
            target.write_bytes(dup)
            sel_path = dest / "selection.json"
            sel = json.loads(sel_path.read_text(encoding="utf-8"))
            sel["sources"][0]["byte_count"] = len(dup)
            sel["sources"][0]["sha256"] = hashlib.sha256(dup).hexdigest()
            sel_path.write_text(json.dumps(sel), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "duplicate JSON field"):
                verifier.verify_fixture(dest)

    def test_stream_observation_validator_enforces_causal_boundary_and_digest(self):
        payload = json.dumps(
            {
                "stream": "btcusdt@markPrice@1s",
                "data": {
                    "e": "markPriceUpdate",
                    "E": 1796805294000,
                    "s": "BTCUSDT",
                    "p": "48348.20",
                    "r": "0.00004845",
                    "T": 1796832000000,
                },
            },
            separators=(",", ":"),
        )
        obs = {
            "rate": "0.00004845",
            "mark_price": "48348.20",
            "event_time": "2026-12-09T08:34:54Z",
            "received_at": "2026-12-09T08:34:54.050000Z",
            "next_funding_time": "2026-12-09T16:00:00Z",
            "source_payload": payload,
            "source_payload_sha256": hashlib.sha256(payload.encode("utf-8")).hexdigest(),
        }
        verified = verifier.verify_stream_observation(obs)
        self.assertTrue(verified["verified"])

        bad_digest = dict(obs, source_payload_sha256="0" * 64)
        with self.assertRaisesRegex(ValueError, "sha256 mismatch"):
            verifier.verify_stream_observation(bad_digest)

        early_receive = dict(obs, received_at="2026-12-09T08:34:53Z")
        with self.assertRaisesRegex(ValueError, "received_at precedes event_time"):
            verifier.verify_stream_observation(early_receive)

    def test_cli_emits_clean_json_without_warnings(self):
        script = Path(__file__).resolve().with_name("verify_funding_stream_provenance.py")
        completed = subprocess.run(
            [sys.executable, "-B", "-W", "error::ResourceWarning", str(script)],
            check=True,
            capture_output=True,
            text=True,
        )
        self.assertEqual(completed.stderr, "")
        payload = json.loads(completed.stdout)
        self.assertEqual(payload["aligned_settlement_boundary_ms"], 1796832000000)


if __name__ == "__main__":
    unittest.main()
