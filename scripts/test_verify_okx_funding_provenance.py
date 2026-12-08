import hashlib
import json
from pathlib import Path
import shutil
import tempfile
import unittest

import verify_okx_funding_provenance as verifier

FIXTURE = (Path(__file__).resolve().parents[1]
           / "crates/apexes-backtest/tests/fixtures/okx-funding-2026-12-01")


class OkxFundingProvenanceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.fixture = self.root / FIXTURE.name
        shutil.copytree(FIXTURE, self.fixture)

    def manifest(self):
        return json.loads((self.fixture / "selection.json").read_text())

    def save_manifest(self, value):
        (self.fixture / "selection.json").write_text(json.dumps(value, separators=(",", ":")))

    def replace_response(self, name, value):
        raw = (json.dumps(value, separators=(",", ":")) + "\n").encode()
        (self.fixture / name).write_bytes(raw)
        manifest = self.manifest()
        manifest["files"][name] = {"bytes": len(raw),
                                   "sha256": hashlib.sha256(raw).hexdigest()}
        self.save_manifest(manifest)

    def test_verifies_retained_rates_signed_cash_and_independent_benchmark(self):
        report = verifier.verify_all(self.root)
        fixture = report["fixtures"][0]
        self.assertTrue(report["positive_and_negative_rates_verified"])
        self.assertEqual([row["funding_rate"] for row in fixture["funding_records"]], [
            "-0.0000141525640385", "0.0000664510338311", "0.0000775424219026"])
        self.assertEqual(len(fixture["mark_price_checks"]), 3)
        self.assertTrue(all(row["confirmed"] for row in fixture["mark_price_checks"]))
        self.assertEqual(fixture["fixed_notional_signed_cash_checks"][0]["long_cash"],
                         "0.1415256403850000")
        self.assertEqual(fixture["fixed_notional_signed_cash_checks"][1]["long_cash"],
                         "-0.6645103383110000")
        benchmark = fixture["leveraged_benchmark"]
        self.assertEqual(verifier.Decimal(benchmark["long_final_equity"]).quantize(
            verifier.Decimal("0.00000001")), verifier.Decimal("10472.06738688"))
        self.assertEqual(verifier.Decimal(benchmark["short_final_equity"]).quantize(
            verifier.Decimal("0.00000001")), verifier.Decimal("9527.93261312"))
        self.assertFalse(report["source_signature_verified"])
        self.assertFalse(report["publication_timestamp_verified"])
        self.assertFalse(report["production_qualified"])

    def test_refuses_raw_response_tampering(self):
        path = self.fixture / "funding-rate.json"
        path.write_bytes(path.read_bytes() + b" ")
        with self.assertRaisesRegex(ValueError, "byte count mismatch|digest mismatch"):
            verifier.verify_fixture(self.fixture)

    def test_refuses_unofficial_endpoint(self):
        manifest = self.manifest()
        manifest["funding_rate_endpoint"] = manifest["funding_rate_endpoint"].replace(
            "www.okx.com", "example.com")
        self.save_manifest(manifest)
        with self.assertRaisesRegex(ValueError, "official OKX"):
            verifier.verify_fixture(self.fixture)

    def test_refuses_endpoint_window_substitution(self):
        manifest = self.manifest()
        manifest["funding_rate_endpoint"] = manifest["funding_rate_endpoint"].replace(
            "1796169600000", "1796169600001")
        self.save_manifest(manifest)
        with self.assertRaisesRegex(ValueError, "after"):
            verifier.verify_fixture(self.fixture)

    def test_refuses_pre_boundary_publication_claim(self):
        manifest = self.manifest()
        manifest["publication_time_note"] = "The rate was available before settlement."
        self.save_manifest(manifest)
        with self.assertRaisesRegex(ValueError, "no-lookahead"):
            verifier.verify_fixture(self.fixture)

    def test_refuses_retrieval_window_before_historical_settlement(self):
        manifest = self.manifest()
        manifest["retrieval_window_by_file_utc"]["funding-rate.json"] = {
            "started_at_utc": "2026-12-01T00:00:00Z",
            "completed_at_utc": "2026-12-01T00:00:01Z"}
        self.save_manifest(manifest)
        with self.assertRaisesRegex(ValueError, "after historical settlement"):
            verifier.verify_fixture(self.fixture)

    def test_refuses_funding_rate_realized_rate_disagreement(self):
        envelope = json.loads((self.fixture / "funding-rate.json").read_text())
        envelope["data"][0]["realizedRate"] = "0.123"
        self.replace_response("funding-rate.json", envelope)
        with self.assertRaisesRegex(ValueError, "differs from realizedRate"):
            verifier.verify_fixture(self.fixture)

    def test_refuses_duplicate_settlement_timestamp(self):
        envelope = json.loads((self.fixture / "funding-rate.json").read_text())
        envelope["data"][0]["fundingTime"] = envelope["data"][1]["fundingTime"]
        self.replace_response("funding-rate.json", envelope)
        with self.assertRaisesRegex(ValueError, "duplicate funding settlement"):
            verifier.verify_fixture(self.fixture)

    def test_refuses_unconfirmed_mark_price_candle(self):
        name = "mark-price-1796083200000.json"
        envelope = json.loads((self.fixture / name).read_text())
        envelope["data"][0][5] = "0"
        self.replace_response(name, envelope)
        with self.assertRaisesRegex(ValueError, "not confirmed"):
            verifier.verify_fixture(self.fixture)

    def test_refuses_mark_price_candle_at_wrong_boundary(self):
        name = "mark-price-1796083200000.json"
        envelope = json.loads((self.fixture / name).read_text())
        envelope["data"][0][0] = "1796083140000"
        self.replace_response(name, envelope)
        with self.assertRaisesRegex(ValueError, "does not open at funding boundary"):
            verifier.verify_fixture(self.fixture)

    def test_refuses_duplicate_json_fields_even_with_updated_digest(self):
        raw = b'{"code":"0","code":"1","data":[],"msg":""}'
        (self.fixture / "funding-rate.json").write_bytes(raw)
        manifest = self.manifest()
        manifest["files"]["funding-rate.json"] = {
            "bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}
        self.save_manifest(manifest)
        with self.assertRaisesRegex(ValueError, "duplicate JSON field"):
            verifier.verify_fixture(self.fixture)

    def test_refuses_unselected_extra_file(self):
        (self.fixture / "extra.json").write_text("{}")
        with self.assertRaisesRegex(ValueError, "missing or unselected"):
            verifier.verify_fixture(self.fixture)

    def test_refuses_symlinked_response_file(self):
        path = self.fixture / "funding-rate.json"
        replacement = self.root / "funding-copy.json"
        replacement.write_bytes(path.read_bytes())
        path.unlink()
        path.symlink_to(replacement)
        with self.assertRaises(OSError):
            verifier.verify_fixture(self.fixture)


if __name__ == "__main__":
    unittest.main()
