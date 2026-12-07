"""Replay and actual detached signature tests for retained Spot evidence."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import unittest

import attest_spot_trade_review as tool
import attest_execution_export as attestation
import canary_audit as audit
from test_review_spot_trade_identities import Fixture


class ReplayTests(unittest.TestCase):
    def inputs(self, fixture):
        selection, report, evidence, manifest, pages = fixture.encode_all()
        receipt = audit.canonical(fixture.review())
        return selection, report, evidence, manifest, receipt, lambda symbol, _: pages[symbol]

    def test_exact_replay_binds_every_evidence_digest(self):
        inputs = self.inputs(Fixture())
        result = tool.statement(*inputs)
        for key, raw in zip(("selection_sha256", "report_sha256", "trade_evidence_sha256",
                             "manifest_sha256", "review_sha256"), inputs):
            self.assertEqual(result[key], attestation.sha(raw))
        self.assertEqual(result["matched_count"], 3)
        self.assertTrue(result["review_replayed"])
        self.assertTrue(result["selected_trade_identity_match"])
        for name in ("database_replayed", "account_scope_independently_verified",
                     "venue_source_authenticity_verified", "venue_coverage_verified",
                     "external_exchange_reconciled", "regulatory_certification"):
            self.assertIs(result[name], False)

    def test_difference_and_warning_preserved(self):
        fixture = Fixture()
        fixture.pages["BTCUSDT"][0]["price"] = "101"
        body = fixture.report["report"]["value"]
        body["snapshot_reconciled"] = False
        body["snapshot_exceptions"] = [{"code": "persisted_reservation_breach"}]
        result = tool.statement(*self.inputs(fixture))
        self.assertEqual(result["changed_count"], 1)
        self.assertEqual(result["oms_reported_exit_code"], 2)
        self.assertFalse(result["selected_trade_identity_match"])

    def test_forged_receipt_rejected_even_if_newly_pinned(self):
        fixture = Fixture()
        fixture.pages["BTCUSDT"][0]["price"] = "101"
        a, b, c, d, raw, loader = self.inputs(fixture)
        for key, val in (("selected_trade_identity_match", True),
                         ("changed_count", 0), ("differences", []),
                         ("oms_trade_count", True), ("venue_coverage_verified", True),
                         ("report_sha256", "0"*64), ("schema_version", True)):
            receipt = json.loads(raw)
            receipt[key] = val
            with self.assertRaises(ValueError):
                tool.statement(a, b, c, d, audit.canonical(receipt), loader)

    def test_reformatted_review_changes_signed_message(self):
        a,b,c,d,raw,loader = self.inputs(Fixture())
        first = tool.statement(a,b,c,d,raw,loader)
        second = tool.statement(a,b,c,d,raw+b"\n",loader)
        self.assertNotEqual(tool.message(first),tool.message(second))

    def test_raw_venue_change_refused(self):
        a,b,c,d,raw,loader = self.inputs(Fixture())
        with self.assertRaises(ValueError):
            tool.statement(a,b,c,d,raw,lambda s,p: loader(s,p)+b" ")


class SignatureTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.captures = self.root / "captures"
        self.captures.mkdir()
        self.fixture = Fixture()
        self.fixture.pages["BTCUSDT"][0]["price"] = "101"
        self.private = self.root / "key.pem"
        self.public = self.root / "pub.pem"
        self.signature = self.root / "signature.bin"
        self.message = self.root / "message.bin"
        self.openssl("genpkey","-algorithm","ED25519","-out",self.private)
        self.openssl("pkey","-in",self.private,"-pubout","-out",self.public)
        der = self.openssl("pkey","-pubin","-in",self.public,"-outform","DER")
        self.pin = hashlib.sha256(der).hexdigest()

    def openssl(self,*args):
        return subprocess.run(["openssl",*map(str,args)],check=True,capture_output=True,timeout=10).stdout

    def args(self):
        a,b,c,d,pages = self.fixture.encode_all()
        args = argparse.Namespace(capture_dir=self.captures,output=self.message,
            public_key=self.public,signature=self.signature,signer_key_sha256=self.pin)
        for name,raw in (("selection",a),("report",b),("trade_evidence",c),
                         ("manifest",d),("review",audit.canonical(self.fixture.review()))):
            path = self.root / (name+".json")
            path.write_bytes(raw)
            setattr(args,name,path)
            setattr(args,name+"_sha256",attestation.sha(raw))
        for symbol,raw in pages.items():
            (self.captures/(symbol+".json")).write_bytes(raw)
        return args

    def sign(self,args):
        result = tool.prepare(args)
        self.assertFalse(result["signature_verified"])
        self.assertEqual(self.message.stat().st_mode & 0o777,0o600)
        self.openssl("pkeyutl","-sign","-inkey",self.private,"-rawin","-in",self.message,"-out",self.signature)
        args.output = self.root/"receipt.json"

    def test_actual_signature_and_warning_receipt(self):
        args = self.args()
        self.sign(args)
        result = tool.verify(args)
        self.assertTrue(result["signature_verified"])
        self.assertEqual(result["statement"]["changed_count"],1)
        self.assertFalse(result["statement"]["selected_trade_identity_match"])
        self.assertEqual(result["signer_key_sha256"],self.pin)
        self.assertEqual(args.output.read_bytes(),audit.canonical(result))
        self.assertEqual(args.output.stat().st_mode&0o777,0o600)
        with self.assertRaises(FileExistsError):
            tool.verify(args)

    def test_review_bytes_repin_cannot_reuse_signature(self):
        args = self.args()
        self.sign(args)
        args.review.write_bytes(args.review.read_bytes()+b"\n")
        with self.assertRaises(ValueError):
            tool.verify(args)
        args.review_sha256 = attestation.sha(args.review.read_bytes())
        with self.assertRaises(ValueError):
            tool.verify(args)
        self.assertFalse(args.output.exists())

    def test_recomputed_changed_capture_cannot_reuse_signature(self):
        args = self.args()
        self.sign(args)
        self.fixture.pages["BTCUSDT"][0]["price"] = "102"
        args = self.args()
        args.output = None
        with self.assertRaises(ValueError):
            tool.verify(args)

    def test_wrong_signer_and_corrupted_signature(self):
        args = self.args()
        self.sign(args)
        args.signer_key_sha256 = "0"*64
        with self.assertRaises(ValueError):
            tool.verify(args)
        args.signer_key_sha256 = self.pin
        self.signature.write_bytes(b"\x00"*64)
        with self.assertRaises(ValueError):
            tool.verify(args)

    def test_cli_refuses_symlink_and_existing_output(self):
        args = self.args()
        self.sign(args)
        command = ["python3","-B",str(Path(tool.__file__)),"verify"]
        for name in ("selection","report","trade_evidence","manifest","review"):
            field = name.replace("_","-")
            command.extend(["--"+field,str(getattr(args,name)),
                            "--"+field+"-sha256",getattr(args,name+"_sha256")])
        command.extend(["--capture-dir",str(args.capture_dir),"--public-key",str(self.public),
                        "--signature",str(self.signature),"--signer-key-sha256",self.pin,
                        "--output",str(args.output)])
        success = subprocess.run(command,capture_output=True,timeout=10)
        self.assertEqual(success.returncode,0,success.stderr)
        before = args.output.read_bytes()
        self.assertEqual(subprocess.run(command,capture_output=True,timeout=10).returncode,1)
        self.assertEqual(args.output.read_bytes(),before)
        args.output.unlink()
        target = self.root/"actual.json"
        args.review.rename(target)
        args.review.symlink_to(target)
        result = subprocess.run(command,capture_output=True,timeout=10)
        self.assertEqual(result.returncode,1)
        self.assertEqual(result.stdout,b"")
        self.assertEqual(result.stderr,b"Spot trade review attestation refused\n")
        self.assertFalse(args.output.exists())


if __name__ == "__main__":
    unittest.main()
