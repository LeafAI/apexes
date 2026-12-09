"""Real detached signatures over independently replayed selected evidence."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from contextlib import ExitStack

import attest_execution_export as attest
import attest_usdm_income_review as tool
import canary_audit as audit
import review_spot_trade_aggregates as aggregate
import review_usdm_income as income
from test_review_usdm_income import Fixture, wire


class SignatureTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.capture_dir = self.root/"trades"
        self.income_dir = self.root/"income"
        self.capture_dir.mkdir()
        self.income_dir.mkdir()
        self.fixture = Fixture()
        self.collector = self.key("collector")
        self.reviewer = self.key("reviewer")
        self.args = argparse.Namespace(
            capture_dir=self.capture_dir, income_dir=self.income_dir,
            collector_key_sha256=self.collector[2], reviewer_key_sha256=self.reviewer[2],
            collector_public_key=self.collector[1], reviewer_public_key=self.reviewer[1],
            collector_signature=self.root/"collector.sig", reviewer_signature=self.root/"reviewer.sig",
            output=self.root/"capture.message",
        )
        self.write_inputs()

    def openssl(self, *args):
        return subprocess.run(["openssl", *map(str,args)], check=True,
                              capture_output=True, timeout=10).stdout

    def key(self, label):
        private, public = self.root/(label+".key"), self.root/(label+".pem")
        self.openssl("genpkey", "-algorithm", "ED25519", "-out", private)
        private.chmod(0o600)
        self.openssl("pkey", "-in", private, "-pubout", "-out", public)
        der = self.openssl("pkey", "-pubin", "-in", public, "-outform", "DER")
        return private, public, hashlib.sha256(der).hexdigest()

    def write_inputs(self):
        a,b,e,m,c,im,pages,rows = self.fixture.encode_income()
        receipt = income.compare(a,b,e,m,c,im,lambda k,p: pages[k],lambda k,p: rows[k])
        for name, raw in (("selection",a),("report",b),("trade_evidence",e),("manifest",m),
                          ("contracts",c),("income_manifest",im),("review",audit.canonical(receipt))):
            path = self.root/(name+".json")
            path.write_bytes(raw)
            setattr(self.args,name,path)
            setattr(self.args,name+"_sha256",attest.sha(raw))
        for directory, captures in ((self.capture_dir,pages),(self.income_dir,rows)):
            for key,raw in captures.items():
                (directory/aggregate.capture_filename(key)).write_bytes(raw)

    def sign(self, key, message, signature):
        self.openssl("pkeyutl","-sign","-inkey",key[0],"-rawin","-in",message,"-out",signature)

    def prepare_both(self):
        a = self.args
        capture = tool.prepare_capture(a)
        self.assertFalse(capture["collector_signature_verified"])
        self.assertFalse(capture["reviewer_signature_verified"])
        self.assertEqual(a.output.stat().st_mode & 0o777,0o600)
        self.sign(self.collector,a.output,a.collector_signature)
        a.output = self.root/"review.message"
        review = tool.prepare_review(a)
        self.assertTrue(review["collector_signature_verified"])
        self.assertFalse(review["reviewer_signature_verified"])
        self.assertEqual(a.output.stat().st_mode & 0o777,0o600)
        self.sign(self.reviewer,a.output,a.reviewer_signature)
        a.output = self.root/"verification.json"
        return capture, review

    def test_real_dual_signatures_exact_scope_and_role_binding(self):
        c, r = self.prepare_both()
        result = tool.verify(self.args)
        self.assertTrue(result["collector_signature_verified"])
        self.assertTrue(result["reviewer_signature_verified"])
        self.assertTrue(result["distinct_key_pins_verified"])
        self.assertEqual(result["collector_statement"],c["statement"])
        self.assertEqual(result["reviewer_statement"],r["statement"])
        self.assertEqual(result["collector_message_sha256"],c["message_sha256"])
        self.assertEqual(result["reviewer_message_sha256"],r["message_sha256"])
        self.assertEqual(r["statement"]["collector_signature_sha256"],
                         attest.sha(self.args.collector_signature.read_bytes()))
        self.assertEqual(r["statement"]["review_sha256"],self.args.review_sha256)
        self.assertTrue(r["statement"]["selected_trade_income_match"])
        for field in tool.SCOPE_KEYS:
            self.assertEqual(c["statement"][field],r["statement"][field])
        self.assertEqual(result["collector_proof"]["key_sha256"],self.collector[2])
        self.assertEqual(result["reviewer_proof"]["key_sha256"],self.reviewer[2])
        self.assertFalse(result["independent_operators_verified"])
        self.assertFalse(result["actual_source_provenance_verified"])
        self.assertFalse(result["external_exchange_reconciled"])
        self.assertFalse(result["regulatory_certification"])
        self.assertFalse(result["trading_authorization"])
        self.assertEqual(self.args.output.read_bytes(),audit.canonical(result))
        self.assertEqual(self.args.output.stat().st_mode & 0o777,0o600)
        self.assertTrue((self.root/"capture.message").read_bytes().startswith(tool.CAPTURE_DOMAIN))
        self.assertTrue((self.root/"review.message").read_bytes().startswith(tool.REVIEW_DOMAIN))

    def test_warning_signatures_bind_differences_not_success(self):
        self.fixture.income[0]["income"] = "-0.5"
        self.fixture.income.append(wire("TRANSFER",100,"","","USDT","1"))
        self.fixture.report["report"]["value"]["snapshot_reconciled"] = False
        self.fixture.report["report"]["value"]["snapshot_exceptions"] = [{"code":"persisted_reservation_breach"}]
        self.write_inputs()
        self.prepare_both()
        result = tool.verify(self.args)["reviewer_statement"]
        self.assertFalse(result["selected_trade_income_match"])
        self.assertEqual(result["comparison_counts"]["amount_mismatch"],1)
        self.assertEqual(result["other_unreconciled_income_count"],1)
        self.assertEqual(result["oms_reported_exit_code"],2)
        for flag in ("database_replayed","account_scope_independently_verified",
                     "actual_wallet_balances_reconciled","actual_funding_reconciled",
                     "actual_realized_pnl_reconciled","capture_source_authenticity_verified",
                     "capture_coverage_verified","external_exchange_reconciled","trading_authorization"):
            self.assertIs(result[flag],False)

    def test_forged_receipt_is_refused_even_with_new_pin(self):
        self.fixture.income[0]["income"] = "-0.5"
        self.write_inputs()
        self.prepare_both()
        original = json.loads(self.args.review.read_bytes())
        for key, value in (("selected_trade_income_match",True),("income_row_count",True),
                           ("comparison_counts",{}),("trade_income_comparisons",[]),
                           ("income_coverage_verified",True),("actual_realized_pnl_reconciled",True),
                           ("manifest_sha256","f"*64),("schema_version",True)):
            forged = dict(original,**{key:value})
            raw = audit.canonical(forged)
            self.args.review.write_bytes(raw)
            self.args.review_sha256 = attest.sha(raw)
            with self.assertRaises(ValueError):
                tool.prepare_review(self.args)
            self.assertFalse(self.args.output.exists())

    def test_role_swap_same_key_and_wrong_pinned_key_refuse(self):
        self.prepare_both()
        self.args.collector_key_sha256 = self.reviewer[2]
        with self.assertRaises(ValueError):
            tool.verify(self.args)
        self.args.collector_key_sha256 = self.collector[2]
        self.args.reviewer_public_key = self.collector[1]
        with self.assertRaises(ValueError):
            tool.verify(self.args)
        self.args.reviewer_public_key = self.reviewer[1]
        self.args.collector_key_sha256,self.args.reviewer_key_sha256 = self.reviewer[2],self.collector[2]
        self.args.collector_public_key,self.args.reviewer_public_key = self.reviewer[1],self.collector[1]
        self.args.collector_signature,self.args.reviewer_signature = self.args.reviewer_signature,self.args.collector_signature
        with self.assertRaises(ValueError):
            tool.verify(self.args)

    def test_cross_domain_signature_substitution_and_truncation_refuse(self):
        self.prepare_both()
        original = self.args.reviewer_signature.read_bytes()
        for raw in (self.args.collector_signature.read_bytes(),original[:-1],b"\0"*64):
            self.args.reviewer_signature.write_bytes(raw)
            with self.assertRaises(ValueError):
                tool.verify(self.args)
            self.assertFalse(self.args.output.exists())
        self.args.reviewer_signature.write_bytes(original)
        self.args.collector_signature.write_bytes(original)
        with self.assertRaises(ValueError):
            tool.prepare_review(self.args)

    def test_capture_mutation_and_newly_pinned_replacement_refuse(self):
        self.prepare_both()
        path = next(self.income_dir.iterdir())
        original = path.read_bytes()
        path.write_bytes(original+b" ")
        with self.assertRaises(ValueError):
            tool.verify(self.args)
        path.write_bytes(original)
        self.fixture.income.append(wire("FUNDING_FEE",100,"","BTCUSDT","USDT","0.01"))
        self.write_inputs()
        # A completely new internally consistent set still cannot reuse
        # the collector's prior signature, even with all new pins.
        with self.assertRaises(ValueError):
            tool.verify(self.args)

    def test_noncanonical_review_and_tampered_input_pins_refuse(self):
        self.prepare_both()
        original = self.args.review.read_bytes()
        self.args.review.write_bytes(original+b"\n")
        self.args.review_sha256 = attest.sha(original+b"\n")
        with self.assertRaises(ValueError):
            tool.prepare_review(self.args)
        self.args.review.write_bytes(original)
        self.args.review_sha256 = attest.sha(original)
        self.args.contracts_sha256 = "0"*64
        with self.assertRaises(ValueError):
            tool.verify(self.args)

    def test_role_pins_are_bound_into_both_messages(self):
        self.prepare_both()
        other = self.key("other")
        self.args.reviewer_key_sha256 = other[2]
        self.args.reviewer_public_key = other[1]
        with self.assertRaises(ValueError):
            tool.prepare_review(self.args)
        # A valid capture message prepared for one reviewer cannot be
        # replayed as a capture claim for a newly selected reviewer.
        with ExitStack() as stack:
            changed,_ = tool.reconstruct(self.args,stack)
        self.assertNotEqual(tool.capture_message(changed),(self.root/"capture.message").read_bytes())

    def test_cli_exclusive_output_and_refusal_are_generic(self):
        self.prepare_both()
        a = self.args
        cmd = [sys.executable,"-B",str(Path(tool.__file__).resolve()),"verify"]
        for name in ("selection","report","trade_evidence","manifest","contracts","income_manifest","review"):
            cmd.extend(["--"+name.replace("_","-"),str(getattr(a,name)),
                        "--"+name.replace("_","-")+"-sha256",getattr(a,name+"_sha256")])
        for name in ("capture_dir","income_dir","collector_key_sha256","reviewer_key_sha256",
                     "collector_public_key","collector_signature","reviewer_public_key","reviewer_signature","output"):
            cmd.extend(["--"+name.replace("_","-"),str(getattr(a,name))])
        result = subprocess.run(cmd,capture_output=True,timeout=20)
        self.assertEqual(result.returncode,0,result.stderr)
        raw = a.output.read_bytes()
        self.assertEqual(raw,result.stdout)
        result = subprocess.run(cmd,capture_output=True,timeout=20)
        self.assertEqual(result.returncode,1)
        self.assertEqual(a.output.read_bytes(),raw)
        a.output.unlink()
        a.collector_signature.write_bytes(b"private response marker")
        result = subprocess.run(cmd,capture_output=True,timeout=20)
        self.assertEqual(result.returncode,1)
        self.assertEqual(result.stdout,b"")
        self.assertEqual(result.stderr,b"USD-M dual-role income attestation refused\n")
        self.assertFalse(a.output.exists())

    def test_symlink_capture_and_signature_inputs_refuse(self):
        self.prepare_both()
        path = next(self.capture_dir.iterdir())
        moved = self.root/"moved.json"
        path.rename(moved)
        path.symlink_to(moved)
        with self.assertRaises(OSError):
            tool.verify(self.args)
        path.unlink()
        moved.rename(path)
        signature = self.args.collector_signature
        target = self.root/"moved.sig"
        signature.rename(target)
        signature.symlink_to(target)
        with self.assertRaises(OSError):
            tool.verify(self.args)


if __name__ == "__main__":
    unittest.main()
