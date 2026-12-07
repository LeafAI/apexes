"""Detached signature and immutable selection tests for restricted OMS exports."""
import argparse
import copy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

import attest_execution_export as tool
import canary_audit as audit

IDENTITY = "a" * 64
JOURNAL = "b" * 64
WINDOW = {"start_inclusive": "2026-12-07T00:00:00.000000001Z",
          "end_exclusive": "2026-12-07T00:00:00.000000002Z"}


def selection(window=None):
    return {"schema_version": 1, "database_identity_sha256": IDENTITY,
            "expected_journal_sha256": JOURNAL, "window": window}


def report(window=None, reconciled=True):
    exceptions = [] if reconciled else [{"code": "persisted_reservation_breach"}]
    if window is None:
        value = dict(schema_version=3, scope=tool.FULL_SCOPE, database="oms", schema="public",
                     order_count=2, fill_count=2, working_orders=0, reservation_breach_orders=0,
                     reservation_breaches=[], pre_trade_risk_refusal_count=0, pre_trade_risk_refusals=[],
                     unresolved_submissions=0, unpriced_fee_count=0, order_status_counts={"Filled": 2},
                     submission_state_counts={}, filled_quantity_by_symbol_side=[{"symbol": "BTCUSDT", "side": "Buy", "quantity": "2.0"}],
                     fees_by_asset={"USDT": "0.20"}, reconciled=reconciled, exceptions=exceptions,
                     journal_sha256=JOURNAL)
    else:
        value = dict(schema_version=1, scope=tool.WINDOW_SCOPE, database="oms", schema="public",
                     window=window, snapshot_journal_sha256=JOURNAL, snapshot_reconciled=reconciled,
                     snapshot_order_count=2, snapshot_fill_count=2, snapshot_refusal_count=0,
                     snapshot_exceptions=exceptions, snapshot_reservation_breaches=[],
                     created_order_ids=[], fill_ids=[], filled_order_ids=[], risk_refusals=[],
                     risk_refusal_counts_by_code={}, amounts=None if not reconciled else {"quantities": [], "fees_by_asset": {}})
    return {"schema_version": 1, "database_identity_sha256": IDENTITY,
            "report": {"kind": "complete" if window is None else "window", "value": value}}


def encode(value):
    return json.dumps(value, indent=2).encode()


class ShapeTests(unittest.TestCase):
    def admit(self, selected, exported):
        return tool.validate_export(encode(selected), encode(exported))

    def test_full_and_window_distinct_versions_and_digests(self):
        for window in (None, WINDOW):
            statement = self.admit(selection(window), report(window))
            self.assertEqual(statement["reported_exit_code"], 0)
            self.assertEqual(statement["window"], window)
            self.assertEqual(statement["journal_sha256"], JOURNAL)
            self.assertFalse(statement["database_replayed"])
            self.assertFalse(statement["exchange_reconciliation_verified"])
            self.assertFalse(statement["regulatory_certification"])
            self.assertEqual(statement["report_sha256"], tool.sha(encode(report(window))))
            self.assertTrue(tool.message(statement).startswith(tool.DOMAIN))

    def test_exception_report_can_be_signed_without_claiming_reconciliation(self):
        for window in (None, WINDOW):
            statement = self.admit(selection(window), report(window, False))
            self.assertEqual(statement["reported_exit_code"], 2)
        inconsistent = report()
        inconsistent["report"]["value"]["exceptions"] = [{"code": "issue"}]
        with self.assertRaises(ValueError):
            self.admit(selection(), inconsistent)

    def test_selection_identity_digest_and_window_mismatch(self):
        cases = [(selection(WINDOW), report()), (selection(), report(WINDOW))]
        for key, value in (("database_identity_sha256", "c"*64), ("expected_journal_sha256", "d"*64)):
            changed = selection()
            changed[key] = value
            cases.append((changed, report()))
        changed = copy.deepcopy(WINDOW)
        changed["end_exclusive"] = "2026-12-07T00:00:00.000000003Z"
        cases.append((selection(changed), report(WINDOW)))
        for selected, exported in cases:
            with self.assertRaises(ValueError):
                self.admit(selected, exported)

    def test_window_offsets_and_nanoseconds(self):
        alternate = {"start_inclusive": "2026-12-07T08:00:00.000000001+08:00",
                     "end_exclusive": "2026-12-07T08:00:00.000000002+08:00"}
        self.assertEqual(self.admit(selection(alternate), report(WINDOW))["window"], WINDOW)
        for value in ("2026-12-07T00:00:00.000000001Z", "2026-12-07T00:00:00.000000000Z",
                      "2026-12-07T00:00:00+00:99", "2026-12-07T00:00:00", "2026-12-07"):
            changed = dict(WINDOW, end_exclusive=value)
            with self.assertRaises(ValueError):
                self.admit(selection(changed), report(WINDOW))

    def test_unknown_schema_and_non_boolean_status_refused(self):
        for key, value in (("schema_version", 2), ("schema_version", True),
                           ("scope", "other"), ("reconciled", 1),
                           ("order_count", -1), ("working_orders", 3), ("extra", 0)):
            changed = report()
            changed["report"]["value"][key] = value
            with self.assertRaises(ValueError, msg=key):
                self.admit(selection(), changed)
        for invalid in (b'{"schema_version":1,"schema_version":1}', b'{"schema_version":NaN}', b""):
            with self.assertRaises(ValueError):
                tool.validate_export(invalid, encode(report()))

    def test_exact_bytes_including_whitespace_bound(self):
        a = tool.validate_export(encode(selection()), encode(report()))
        b = tool.validate_export(encode(selection()) + b"\n", encode(report()) + b"\n")
        self.assertNotEqual(tool.message(a), tool.message(b))


class SignatureTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.selection = self.root / "selection.json"
        self.report = self.root / "report.json"
        self.selection.write_bytes(encode(selection(WINDOW)))
        self.report.write_bytes(encode(report(WINDOW, False)))
        self.private = self.root / "signer.key"
        self.public = self.root / "signer.pem"
        self.message = self.root / "message.bin"
        self.signature = self.root / "signature.bin"
        self.openssl("genpkey", "-algorithm", "ED25519", "-out", self.private)
        self.openssl("pkey", "-in", self.private, "-pubout", "-out", self.public)
        der = self.openssl("pkey", "-pubin", "-in", self.public, "-outform", "DER")
        self.fingerprint = hashlib.sha256(der).hexdigest()

    def openssl(self, *args):
        return subprocess.run(["openssl", *map(str,args)], check=True, capture_output=True, timeout=10).stdout

    def args(self, output=None):
        return argparse.Namespace(selection=self.selection, report=self.report,
            selection_sha256=tool.sha(self.selection.read_bytes()), report_sha256=tool.sha(self.report.read_bytes()),
            output=output, public_key=self.public, signature=self.signature, signer_key_sha256=self.fingerprint)

    def sign(self):
        args = self.args(self.message)
        prepared = tool.prepare(args)
        self.assertFalse(prepared["signature_verified"])
        self.assertEqual(self.message.stat().st_mode & 0o777, 0o600)
        self.openssl("pkeyutl", "-sign", "-inkey", self.private, "-rawin", "-in", self.message, "-out", self.signature)
        return args

    def test_actual_ed25519_signature_and_private_receipt(self):
        self.sign()
        output = self.root / "receipt.json"
        verified = tool.verify(self.args(output))
        self.assertTrue(verified["signature_verified"])
        self.assertEqual(verified["statement"]["reported_exit_code"], 2)
        self.assertEqual(verified["signer_key_sha256"], self.fingerprint)
        self.assertEqual(output.read_bytes(), audit.canonical(verified))
        self.assertEqual(output.stat().st_mode & 0o777, 0o600)
        with self.assertRaises(FileExistsError):
            tool.verify(self.args(output))

    def test_byte_tampering_refuses_even_with_new_report_pin(self):
        args = self.sign()
        self.report.write_bytes(self.report.read_bytes() + b"\n")
        with self.assertRaises(ValueError):
            tool.verify(args)
        with self.assertRaises(ValueError):
            tool.verify(self.args())
        self.report.write_bytes(encode(report(WINDOW, False)))
        self.selection.write_bytes(self.selection.read_bytes() + b"\n")
        with self.assertRaises(ValueError):
            tool.verify(self.args())

    def test_wrong_key_and_signature_fail(self):
        self.sign()
        args = self.args()
        args.signer_key_sha256 = "0"*64
        with self.assertRaises(ValueError):
            tool.verify(args)
        self.signature.write_bytes(b"\x00"*64)
        with self.assertRaises(ValueError):
            tool.verify(self.args())

    def test_symlink_hardlink_and_no_overwrite(self):
        self.sign()
        with self.assertRaises(FileExistsError):
            tool.prepare(self.args(self.message))
        path = self.root / "link.json"
        path.symlink_to(self.report)
        args = self.args()
        args.report = path
        with self.assertRaises(OSError):
            tool.verify(args)
        path.unlink()
        os.link(self.report, path)
        with self.assertRaises(ValueError):
            tool.verify(self.args())

    def test_cli_failure_is_sanitized_and_no_receipt(self):
        self.sign()
        receipt = self.root / "refused.json"
        command = ["python3", str(Path(tool.__file__)), "verify",
                   "--selection", str(self.selection), "--selection-sha256", tool.sha(self.selection.read_bytes()),
                   "--report", str(self.report), "--report-sha256", "0"*64,
                   "--public-key", str(self.public), "--signature", str(self.signature),
                   "--signer-key-sha256", self.fingerprint, "--output", str(receipt)]
        result = subprocess.run(command, capture_output=True, timeout=10)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stdout, b"")
        self.assertEqual(result.stderr, b"execution export attestation refused\n")
        self.assertFalse(receipt.exists())


if __name__ == "__main__":
    unittest.main()
