import hashlib
import json
from pathlib import Path
import shutil
import tempfile
import unittest

import verify_funding_provenance as verifier

FIXTURES = Path(__file__).resolve().parents[1] / "crates/apexes-backtest/tests/fixtures"
POSITIVE = "binance-funding-2026-12-01"
NEGATIVE = "binance-funding-negative-2026-11-21"


class FundingProvenanceReviewTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        for name in (POSITIVE, NEGATIVE):
            shutil.copytree(FIXTURES / name, self.root / name)

    def directory(self, positive=True):
        return self.root / (POSITIVE if positive else NEGATIVE)

    def manifest(self, positive=True):
        path = self.directory(positive) / "selection.json"
        return json.loads(path.read_text())

    def save_manifest(self, value, positive=True):
        (self.directory(positive) / "selection.json").write_text(
            json.dumps(value, separators=(",", ":")))

    def replace_response(self, name, value, positive=True):
        directory = self.directory(positive)
        raw = (json.dumps(value, separators=(",", ":")) + "\n").encode()
        (directory / name).write_bytes(raw)
        manifest = self.manifest(positive)
        manifest["files"][name] = {"bytes": len(raw),
                                   "sha256": hashlib.sha256(raw).hexdigest()}
        self.save_manifest(manifest, positive)

    def test_verifies_positive_and_negative_fixtures_and_benchmark(self):
        result = verifier.verify_all(self.root)
        self.assertTrue(result["positive_and_negative_rates_verified"])
        self.assertFalse(result["source_signature_verified"])
        self.assertFalse(result["publication_timestamp_verified"])
        positive, negative = result["fixtures"]
        self.assertEqual(len(positive["funding_records"]), 3)
        self.assertEqual(len(negative["funding_records"]), 1)
        self.assertEqual(positive["publication_availability"], "settlement_boundary_only")
        self.assertEqual(negative["funding_records"][0]["funding_rate"], "-0.00006069")
        benchmark = positive["leveraged_benchmark"]
        self.assertEqual(verifier.Decimal(benchmark["long_final_equity"]).quantize(
            verifier.Decimal("0.00000001")), verifier.Decimal("10470.01089889"))
        self.assertEqual(verifier.Decimal(benchmark["short_final_equity"]).quantize(
            verifier.Decimal("0.00000001")), verifier.Decimal("9529.98910111"))
        self.assertGreater(len(positive["signed_cash_checks"]), 0)
        self.assertEqual(negative["signed_cash_checks"][0]["funding_cash"],
                         str(-verifier.Decimal("1.25") * verifier.Decimal("58917.67699275")
                             * verifier.Decimal("-0.00006069")))

    def test_refuses_raw_body_tampering(self):
        path = self.directory() / "funding-rate.json"
        path.write_bytes(path.read_bytes() + b" ")
        with self.assertRaisesRegex(ValueError, "byte count mismatch|digest mismatch"):
            verifier.verify_fixture(self.directory())

    def test_refuses_metadata_byte_count_mismatch(self):
        manifest = self.manifest()
        manifest["files"]["funding-rate.json"]["bytes"] += 1
        self.save_manifest(manifest)
        with self.assertRaisesRegex(ValueError, "byte count mismatch"):
            verifier.verify_fixture(self.directory())

    def test_refuses_unofficial_funding_endpoint(self):
        manifest = self.manifest()
        manifest["funding_rate_endpoint"] = manifest["funding_rate_endpoint"].replace(
            "fapi.binance.com", "example.com")
        self.save_manifest(manifest)
        with self.assertRaisesRegex(ValueError, "official Binance"):
            verifier.verify_fixture(self.directory())

    def test_refuses_funding_endpoint_window_substitution(self):
        manifest = self.manifest()
        manifest["funding_rate_endpoint"] = manifest["funding_rate_endpoint"].replace(
            "1796169599999", "1796140800999")
        self.save_manifest(manifest)
        with self.assertRaisesRegex(ValueError, "endTime"):
            verifier.verify_fixture(self.directory())

    def test_refuses_claimed_pre_boundary_publication(self):
        manifest = self.manifest()
        manifest["publication_time_note"] = "Final funding rate was available before the boundary."
        self.save_manifest(manifest)
        with self.assertRaisesRegex(ValueError, "no-lookahead"):
            verifier.verify_fixture(self.directory())

    def test_refuses_submillisecond_funding_boundary(self):
        manifest = self.manifest()
        manifest["selected_funding_boundaries_utc"][0] = "2026-12-01T00:00:00.000500Z"
        self.save_manifest(manifest)
        with self.assertRaisesRegex(ValueError, "exact 8-hour"):
            verifier.verify_fixture(self.directory())

    def test_refuses_retrieval_before_settlement_boundary(self):
        manifest = self.manifest()
        manifest["retrieval_window_by_file_utc"]["funding-rate.json"].update(
            started_at_utc="2026-12-01T00:00:00Z",
            completed_at_utc="2026-12-01T00:00:01Z")
        self.save_manifest(manifest)
        with self.assertRaisesRegex(ValueError, "after historical settlement"):
            verifier.verify_fixture(self.directory())

    def test_refuses_mark_candle_extending_past_its_interval(self):
        name = "mark-price-0000.json"
        candles = json.loads((self.directory() / name).read_text())
        candles[0][6] += 60_000
        self.replace_response(name, candles)
        with self.assertRaisesRegex(ValueError, "close time"):
            verifier.verify_fixture(self.directory())

    def test_refuses_reversed_retrieval_window(self):
        manifest = self.manifest()
        manifest["retrieval_window_by_file_utc"]["funding-rate.json"].update(
            started_at_utc="2026-12-04T00:00:00Z",
            completed_at_utc="2026-12-03T00:00:00Z")
        self.save_manifest(manifest)
        with self.assertRaisesRegex(ValueError, "reversed"):
            verifier.verify_fixture(self.directory())

    def test_refuses_funding_timestamp_outside_boundary_tolerance(self):
        records = json.loads((self.directory() / "funding-rate.json").read_text())
        records[0]["fundingTime"] += 1001
        self.replace_response("funding-rate.json", records)
        with self.assertRaisesRegex(ValueError, "one-second"):
            verifier.verify_fixture(self.directory())

    def test_refuses_special_rate_type(self):
        records = json.loads((self.directory() / "funding-rate.json").read_text())
        records[0]["rateType"] = "Special"
        self.replace_response("funding-rate.json", records)
        with self.assertRaisesRegex(ValueError, "special rate"):
            verifier.verify_fixture(self.directory())

    def test_refuses_duplicate_json_fields_even_with_updated_digest(self):
        directory = self.directory()
        raw = b'[{"symbol":"BTCUSDT","symbol":"ETHUSDT"}]\n'
        (directory / "funding-rate.json").write_bytes(raw)
        manifest = self.manifest()
        manifest["files"]["funding-rate.json"] = {
            "bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}
        self.save_manifest(manifest)
        with self.assertRaisesRegex(ValueError, "duplicate JSON field"):
            verifier.verify_fixture(directory)

    def test_refuses_funding_mark_outside_independent_candle(self):
        name = "mark-price-0000.json"
        candles = json.loads((self.directory() / name).read_text())
        candles[0][2] = "1"
        self.replace_response(name, candles)
        with self.assertRaisesRegex(ValueError, "outside independent"):
            verifier.verify_fixture(self.directory())

    def test_refuses_wrong_rate_sign_for_positive_fixture(self):
        records = json.loads((self.directory() / "funding-rate.json").read_text())
        records[0]["fundingRate"] = "-0.00009087"
        self.replace_response("funding-rate.json", records)
        with self.assertRaisesRegex(ValueError, "declared funding sign"):
            verifier.verify_fixture(self.directory())

    def test_refuses_wrong_rate_sign_for_negative_fixture(self):
        records = json.loads((self.directory(False) / "funding-rate.json").read_text())
        records[0]["fundingRate"] = "0.00006069"
        self.replace_response("funding-rate.json", records, False)
        with self.assertRaisesRegex(ValueError, "declared funding sign"):
            verifier.verify_fixture(self.directory(False))

    def test_refuses_leveraged_benchmark_identity_drift(self):
        records = json.loads((self.directory() / "funding-rate.json").read_text())
        records[-1]["markPrice"] = "62000"
        self.replace_response("funding-rate.json", records)
        # Update the corresponding independent candle range as well, so the
        # independent mark check passes and the separate benchmark identity
        # check is the reason for refusal.
        candles = json.loads((self.directory() / "mark-price-1600.json").read_text())
        candles[0][2] = "62001"
        candles[0][3] = "61999"
        self.replace_response("mark-price-1600.json", candles)
        with self.assertRaisesRegex(ValueError, "benchmark identity"):
            verifier.verify_fixture(self.directory())

    def test_refuses_unselected_extra_file(self):
        (self.directory() / "unselected.json").write_text("{}")
        with self.assertRaisesRegex(ValueError, "missing or unselected"):
            verifier.verify_fixture(self.directory())

    def test_refuses_missing_response_file(self):
        (self.directory(False) / "mark-price.json").unlink()
        with self.assertRaisesRegex(ValueError, "missing or unselected"):
            verifier.verify_fixture(self.directory(False))

    def test_refuses_symlinked_response_file(self):
        path = self.directory(False) / "mark-price.json"
        replacement = self.root / "mark-price-copy.json"
        replacement.write_bytes(path.read_bytes())
        path.unlink()
        path.symlink_to(replacement.name)
        with self.assertRaises(OSError):
            verifier.verify_fixture(self.directory(False))


if __name__ == "__main__":
    unittest.main()
