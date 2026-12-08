"""Native replay admission and exact comparison of signed Spot trade reviews."""
import copy
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

import attest_execution_export as attest
import attest_spot_trade_review as signed
import canary_audit as audit
import replay_execution_export as replay
import replay_spot_trade_review as tool
import test_attest_spot_trade_review as fixtures


@unittest.skipUnless(sys.platform == "linux" and hasattr(os, "memfd_create"),
                     "sealed replay requires Linux")
class NativeReplayTests(unittest.TestCase):
    setUp = fixtures.SignatureTests.setUp
    openssl = fixtures.SignatureTests.openssl
    args = fixtures.SignatureTests.args
    sign = fixtures.SignatureTests.sign

    def prepare(self, *, match=True, warning=False, mutation=None, code=None, format_output=False):
        # The signature fixture deliberately starts with a differing venue
        # price. Restore just that field for clean cases, keeping the local
        # evidence independent of subsequent capture modifications.
        if match:
            self.fixture.pages["BTCUSDT"][0]["price"] = self.fixture.evidence["trades"][0]["price"]
        if warning:
            body = self.fixture.report["report"]["value"]
            body["snapshot_reconciled"] = False
            body["snapshot_exceptions"] = [{"code": "persisted_reservation_breach"}]
        args = self.args()
        self.sign(args)
        value = audit.parse(args.review.read_bytes(), signed.MAX_RECEIPT)
        for name in ("database_identity", "journal", "account_scope"):
            setattr(args, name + "_sha256", value[name + "_sha256"])
        args.exporter = self.root / "exporter"
        raw = args.trade_evidence.read_bytes()
        if mutation is not None:
            parsed = json.loads(raw)
            mutation(parsed)
            raw = audit.canonical(parsed)
        if format_output:
            raw = json.dumps(json.loads(raw), indent=2).encode()
        status = value["oms_reported_exit_code"] if code is None else code
        selection = args.selection.read_bytes()
        script = (
            "#!/usr/bin/python3\n"
            "import os, sys\n"
            "from pathlib import Path\n"
            "assert sys.argv[1] == '--trade-evidence' and len(sys.argv) == 3\n"
            f"assert Path(sys.argv[2]).read_bytes() == {selection!r}\n"
            "assert Path(sys.argv[2]).stat().st_mode & 0o777 == 0o600\n"
            "assert os.environ['APEXES_EXECUTION_REPORT_POSTGRES_URL'] == 'fixture://restricted'\n"
            "assert 'TRADING_SECRET' not in os.environ and 'PGOPTIONS' not in os.environ\n"
            f"sys.stdout.buffer.write({raw!r})\n"
            f"sys.exit({status})\n"
        )
        args.exporter.unlink(missing_ok=True)
        args.exporter.write_text(script)
        args.exporter.chmod(0o500)
        args.exporter_sha256 = attest.sha(args.exporter.read_bytes())
        return args

    def env(self):
        return {replay.URL_ENV: "fixture://restricted", "TRADING_SECRET": "not-forwarded",
                "PGOPTIONS": "not-forwarded"}

    def run_review(self, args):
        return tool.run(args, self.env())

    def assert_not_executed(self, args):
        with patch.object(replay, "pinned_exporter") as pin, patch.object(replay, "bounded_export") as child:
            with self.assertRaises((ValueError, OSError)):
                self.run_review(args)
            pin.assert_not_called()
            child.assert_not_called()
        self.assertFalse(args.output.exists())

    def test_full_match_binds_selected_signature_and_native_bytes(self):
        args = self.prepare()
        with patch.object(replay, "bounded_export", wraps=replay.bounded_export) as child:
            receipt = self.run_review(args)
        self.assertEqual(child.call_count, 1)
        self.assertEqual(child.call_args.kwargs["mode"], "--trade-evidence")
        self.assertEqual(receipt["kind"], "selected_signed_spot_trade_review_native_replay")
        self.assertEqual(receipt["statement"]["trade_evidence_sha256"], args.trade_evidence_sha256)
        self.assertEqual(receipt["replayed_trade_evidence_sha256"], args.trade_evidence_sha256)
        self.assertEqual(receipt["replayed_trade_evidence_bytes"], args.trade_evidence.stat().st_size)
        self.assertEqual(receipt["exporter_sha256"], args.exporter_sha256)
        self.assertEqual(receipt["signer_key_sha256"], args.signer_key_sha256)
        self.assertEqual(receipt["signature_sha256"], attest.sha(args.signature.read_bytes()))
        self.assertEqual(receipt["message_sha256"], attest.sha(self.message.read_bytes()))
        self.assertTrue(receipt["signature_verified"])
        self.assertTrue(receipt["database_replayed"])
        self.assertTrue(receipt["selected_trade_identity_match"])
        self.assertTrue(receipt["typed_trade_evidence_matched"])
        self.assertTrue(receipt["embedded_window_report_matched"])
        self.assertTrue(receipt["exact_trade_evidence_bytes_matched"])
        self.assertFalse(receipt["statement"]["database_replayed"])
        for key in ("account_scope_independently_verified", "venue_source_authenticity_verified",
                    "venue_coverage_verified", "external_exchange_reconciled",
                    "external_custody_verified", "exporter_build_provenance_verified",
                    "regulatory_certification"):
            self.assertIs(receipt[key], False)
        self.assertEqual(args.output.read_bytes(), audit.canonical(receipt))
        self.assertEqual(args.output.stat().st_mode & 0o777, 0o600)

    def test_noncanonical_native_format_preserves_signed_digest_and_typed_match(self):
        args = self.prepare(format_output=True)
        receipt = self.run_review(args)
        self.assertFalse(receipt["exact_trade_evidence_bytes_matched"])
        self.assertTrue(receipt["typed_trade_evidence_matched"])
        self.assertNotEqual(receipt["replayed_trade_evidence_sha256"], args.trade_evidence_sha256)
        self.assertEqual(receipt["statement"]["trade_evidence_sha256"], args.trade_evidence_sha256)

    def cli(self, args):
        command = [sys.executable, "-B", str(Path(tool.__file__))]
        for field in ("selection", "report", "trade_evidence", "manifest", "review", "exporter",
                      "database_identity", "journal", "account_scope", "signer_key"):
            if hasattr(args, field):
                command.extend(["--" + field.replace("_", "-"), str(getattr(args, field))])
            command.extend(["--" + field.replace("_", "-") + "-sha256",
                            getattr(args, field + "_sha256")])
        for field in ("capture_dir", "public_key", "signature", "output"):
            command.extend(["--" + field.replace("_", "-"), str(getattr(args, field))])
        return subprocess.run(command, env=dict(os.environ, **self.env()), capture_output=True, timeout=20)

    def test_mismatched_venue_trade_is_preserved_as_exit_two(self):
        args = self.prepare(match=False)
        result = self.cli(args)
        self.assertEqual(result.returncode, 2, result.stderr)
        receipt = json.loads(result.stdout)
        self.assertFalse(receipt["selected_trade_identity_match"])
        self.assertEqual(receipt["statement"]["changed_count"], 1)
        self.assertEqual(receipt["oms_reported_exit_code"], 0)
        self.assertTrue(receipt["database_replayed"])

    def test_native_warning_status_is_not_upgraded(self):
        args = self.prepare(warning=True)
        result = self.cli(args)
        self.assertEqual(result.returncode, 2, result.stderr)
        receipt = json.loads(result.stdout)
        self.assertTrue(receipt["selected_trade_identity_match"])
        self.assertEqual(receipt["oms_reported_exit_code"], 2)
        self.assertTrue(receipt["database_replayed"])

    def test_independent_identity_account_journal_and_signer_pins(self):
        args = self.prepare()
        for field in ("database_identity", "journal", "account_scope", "signer_key"):
            with self.subTest(field=field):
                bad = copy.copy(args)
                setattr(bad, field + "_sha256", "0"*64)
                self.assert_not_executed(bad)

    def test_all_selected_file_pins_checked_before_executable(self):
        args = self.prepare()
        for field in ("selection", "report", "trade_evidence", "manifest", "review"):
            with self.subTest(field=field):
                bad = copy.copy(args)
                setattr(bad, field + "_sha256", "0"*64)
                self.assert_not_executed(bad)

    def test_corrupted_signature_refuses_before_native_execution(self):
        args = self.prepare()
        args.signature.write_bytes(b"\0"*64)
        self.assert_not_executed(args)

    def test_capture_drift_refuses_before_execution(self):
        args = self.prepare()
        file = next(args.capture_dir.iterdir())
        file.write_bytes(file.read_bytes()+b" ")
        self.assert_not_executed(args)

    def test_forged_review_even_if_repinned_refuses_before_execution(self):
        args = self.prepare(match=False)
        receipt = json.loads(args.review.read_bytes())
        receipt["selected_trade_identity_match"] = True
        args.review.write_bytes(audit.canonical(receipt))
        args.review_sha256 = attest.sha(args.review.read_bytes())
        self.assert_not_executed(args)

    def test_identity_mutation_with_unchanged_native_totals_refused(self):
        args = self.prepare(mutation=lambda row: row["trades"][0].update(exchange_trade_id="999"))
        with self.assertRaisesRegex(ValueError, "native trade evidence differs"):
            self.run_review(args)
        self.assertFalse(args.output.exists())

    def test_ordinal_mutation_refused_even_if_trade_set_matches(self):
        args = self.prepare(mutation=lambda row: row["trades"].reverse())
        with self.assertRaisesRegex(ValueError, "native trade evidence differs"):
            self.run_review(args)
        self.assertFalse(args.output.exists())

    def test_decimal_scale_mutation_refused(self):
        def mutate(row):
            value = row["trades"][0]["quantity"]
            row["trades"][0]["quantity"] = value + ("0" if "." in value else ".0")
        args = self.prepare(mutation=mutate)
        with self.assertRaisesRegex(ValueError, "native trade evidence differs"):
            self.run_review(args)
        self.assertFalse(args.output.exists())

    def test_embedded_report_mutation_refused(self):
        args = self.prepare(mutation=lambda row: row["report"].update(database_identity_sha256="0"*64))
        with self.assertRaisesRegex(ValueError, "native trade evidence differs"):
            self.run_review(args)
        self.assertFalse(args.output.exists())

    def test_native_status_mismatch_and_refusal(self):
        args = self.prepare(code=2)
        with self.assertRaisesRegex(ValueError, "status differs"):
            self.run_review(args)
        self.assertFalse(args.output.exists())
        # Simulate a restricted exporter refusing database admission.
        with patch.object(replay, "bounded_export", side_effect=ValueError("restricted exporter refused")):
            with self.assertRaisesRegex(ValueError, "exporter refused"):
                self.run_review(args)
        self.assertFalse(args.output.exists())

    def test_wrong_exporter_digest_never_executes(self):
        args = self.prepare()
        args.exporter_sha256 = "f"*64
        with patch.object(replay, "bounded_export") as child:
            with self.assertRaisesRegex(ValueError, "exporter digest mismatch"):
                self.run_review(args)
            child.assert_not_called()
        self.assertFalse(args.output.exists())

    def test_late_capture_mutation_refuses_receipt(self):
        args = self.prepare()
        path = next(args.capture_dir.iterdir())
        actual = replay.bounded_export
        def mutate(*pos, **kw):
            result = actual(*pos, **kw)
            path.write_bytes(path.read_bytes()+b" ")
            return result
        with patch.object(replay, "bounded_export", side_effect=mutate):
            with self.assertRaises(ValueError):
                self.run_review(args)
        self.assertFalse(args.output.exists())

    def test_existing_output_and_missing_connection(self):
        args = self.prepare()
        with patch.object(signed, "read_inputs") as read:
            with self.assertRaisesRegex(ValueError, "URL missing"):
                tool.run(args, {})
            read.assert_not_called()
        args.output.write_bytes(b"prior")
        with patch.object(replay, "bounded_export") as child:
            with self.assertRaisesRegex(ValueError, "destination already exists"):
                self.run_review(args)
            child.assert_not_called()
        self.assertEqual(args.output.read_bytes(), b"prior")

    def test_cli_refusal_has_no_receipt_or_secret_diagnostic(self):
        args = self.prepare(code=1)
        result = self.cli(args)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stdout, b"")
        self.assertEqual(result.stderr, b"signed Spot trade native replay refused\n")
        self.assertFalse(args.output.exists())

    def test_bounded_runner_rejects_unknown_mode_before_child(self):
        args = self.prepare()
        with replay.pinned_exporter(args.exporter, args.exporter_sha256) as fd:
            with patch.object(subprocess, "Popen") as child:
                with self.assertRaisesRegex(ValueError, "unsupported exporter mode"):
                    replay.bounded_export(fd, args.selection.read_bytes(), self.env(), mode="--unknown")
                child.assert_not_called()


if __name__ == "__main__":
    unittest.main()
