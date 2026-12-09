"""Strict projection admission and real detached Ed25519 signature tests."""
import argparse
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
import uuid

import attest_execution_export as report_tool
import attest_submission_refusals as tool
import canary_audit as audit
from test_attest_execution_export import report, selection, encode, JOURNAL, WINDOW

START = "2026-12-07T00:00:00.000000001Z"
END = "2026-12-07T00:00:00.000000003Z"
AT = "2026-12-07T00:00:00.000000002Z"
HASH = "e"*64


def row(number, kind=None):
    return {
        "order_id": str(uuid.UUID(int=number)),
        "instrument": {"venue":"Binance", "asset_class":"Spot", "symbol":"BTCUSDT", "side":"Buy"},
        "created_at": START, "updated_at": END,
        "refusal_kind": kind, "refused_at": AT if kind else None,
        "gateway_reason_sha256": HASH if kind == "gateway_definite_rejection" else None,
    }


def evidence(reconciled=True, rows=None):
    if rows is None:
        rows = [row(1),row(2,"local_health_gate"),row(3,"gateway_definite_rejection")]
    embedded = report(reconciled=reconciled)
    value = embedded["report"]["value"]
    value.update(order_count=2+len(rows),
                 order_status_counts={"Filled":2,"Rejected":len(rows)},
                 submission_state_counts={"Accepted":2,"Rejected":len(rows)})
    return {"schema_version":1,"scope":tool.SCOPE,"report":embedded,"rejected_orders":rows}


class AdmissionTests(unittest.TestCase):
    def admit(self, value=None, selected=None):
        return tool.validate_export(encode(selection() if selected is None else selected),
                                    encode(evidence() if value is None else value))

    def test_exact_outer_bytes_and_independent_classification_counts(self):
        value = evidence()
        statement = self.admit(value)
        self.assertEqual(statement["evidence_sha256"],report_tool.sha(encode(value)))
        self.assertEqual(statement["embedded_report_canonical_sha256"],
                         report_tool.sha(audit.canonical(value["report"])))
        self.assertEqual(statement["journal_sha256"],JOURNAL)
        self.assertEqual(statement["rejected_order_count"],3)
        self.assertEqual(statement["snapshot_order_count"],5)
        self.assertEqual(statement["snapshot_fill_count"],2)
        self.assertEqual(statement["snapshot_pre_trade_risk_refusal_count"],0)
        self.assertEqual(statement["refusal_kind_counts"],dict.fromkeys(tool.KINDS,1))
        self.assertEqual(statement["reported_exit_code"],0)
        for flag in ("database_replayed","projection_completeness_independently_verified",
                     "gateway_reason_preimage_verified","exchange_reconciliation_verified",
                     "regulatory_certification"):
            self.assertIs(statement[flag],False)
        self.assertTrue(tool.message(statement).startswith(tool.DOMAIN))
        self.assertFalse(tool.message(statement).startswith(report_tool.DOMAIN))

    def test_empty_and_exception_reports(self):
        empty=self.admit(evidence(rows=[]))
        self.assertEqual(empty["rejected_order_count"],0)
        self.assertEqual(empty["refusal_kind_counts"],dict.fromkeys(tool.KINDS,0))
        self.assertEqual(self.admit(evidence(False))["reported_exit_code"],2)
        value=evidence(rows=[])
        del value["report"]["report"]["value"]["order_status_counts"]["Rejected"]
        self.assertEqual(self.admit(value)["rejected_order_count"],0)

    def test_mandatory_complete_selection(self):
        for chosen in (selection(WINDOW),dict(selection(),expected_journal_sha256=None),
                       dict(selection(),expected_journal_sha256="0"*64),
                       dict(selection(),database_identity_sha256="0"*64)):
            with self.assertRaises(ValueError):
                self.admit(selected=chosen)
        missing=selection()
        missing.pop("expected_journal_sha256")
        with self.assertRaises(ValueError):
            self.admit(selected=missing)

    def test_unsupported_outer_or_embedded_schema(self):
        for change in ({"schema_version":True},{"schema_version":2},
                       {"scope":"unknown"},{"extra":"forged"},{"report":report(WINDOW)}):
            with self.assertRaises(ValueError):
                self.admit(dict(evidence(),**change))
        value=evidence()
        value["report"]["report"]["value"]["schema_version"]=2
        with self.assertRaises(ValueError):
            self.admit(value)
        for raw in (b'{"schema_version":1,"schema_version":1}',b'{"scope":NaN}',b""):
            with self.assertRaises(ValueError):
                tool.validate_export(encode(selection()),raw)

    def test_counts_and_sorted_identity_projection(self):
        for mutate in (
            lambda x:x["rejected_orders"].pop(),
            lambda x:x["rejected_orders"].append(row(4)),
            lambda x:x["rejected_orders"].reverse(),
            lambda x:x["rejected_orders"].__setitem__(1,row(1)),
            lambda x:x["report"]["report"]["value"]["order_status_counts"].update(Rejected=True),
            lambda x:x["report"]["report"]["value"]["order_status_counts"].update(Rejected=-1),
            lambda x:x["report"]["report"]["value"]["order_status_counts"].update(Unknown=0),
            lambda x:x["report"]["report"]["value"].update(order_count=6),
            lambda x:x["report"]["report"]["value"].update(order_status_counts=[]),
        ):
            value=evidence()
            mutate(value)
            with self.assertRaises(ValueError):
                self.admit(value)

    def test_invalid_uuid_and_instrument_shape(self):
        for change in (
            {"order_id":str(uuid.UUID(int=0))},
            {"order_id":"bad"},
            {"order_id":"00000000000000000000000000000001"},
            {"order_id":"00000000-0000-0000-0000-00000000000A"},
            {"instrument":{"venue":"Binance","asset_class":"Spot","symbol":"BTCUSDT","side":"BUY"}},
            {"instrument":{"venue":"Binance","asset_class":"Spot","symbol":"\n","side":"Buy"}},
            {"instrument":{"venue":"Binance","asset_class":"Spot","symbol":"BTCUSDT","side":"Buy","extra":0}},
            {"instrument":None},
        ):
            value=evidence()
            value["rejected_orders"][0].update(change)
            with self.assertRaises(ValueError):
                self.admit(value)

    def test_timestamp_nanosecond_order_and_offset_equivalence(self):
        value=evidence()
        value["rejected_orders"][1]["refused_at"]="2026-12-07T09:00:00.000000002+09:00"
        self.assertEqual(self.admit(value)["rejected_order_count"],3)
        for change in (
            {"created_at":END,"updated_at":START},
            {"refused_at":"2026-12-07T00:00:00.000000000Z"},
            {"refused_at":"2026-12-07T00:00:00.000000004Z"},
            {"refused_at":"2026-12-07T00:00:00.000000002+00:99"},
            {"refused_at":None},
        ):
            value=evidence()
            value["rejected_orders"][1].update(change)
            with self.assertRaises(ValueError):
                self.admit(value)

    def test_no_partial_or_fabricated_provenance(self):
        for index,change in (
            (0,{"refused_at":AT}),
            (0,{"gateway_reason_sha256":HASH}),
            (0,{"refusal_kind":"unclassified"}),
            (0,{"refusal_kind":"local_health_gate"}),
            (1,{"gateway_reason_sha256":HASH}),
            (1,{"refusal_kind":"gateway_definite_rejection"}),
            (2,{"gateway_reason_sha256":None}),
            (2,{"gateway_reason_sha256":"E"*64}),
            (2,{"refusal_kind":"exchange_rejection"}),
            (2,{"refusal_kind":True}),
            (2,{"raw_reason":"secret"}),
        ):
            value=evidence()
            value["rejected_orders"][index].update(change)
            with self.assertRaises(ValueError):
                self.admit(value)

    def test_exact_whitespace_and_reason_digest_change_message(self):
        value=evidence()
        selected=encode(selection())
        a=tool.validate_export(selected,encode(value))
        b=tool.validate_export(selected,encode(value)+b"\n")
        c=tool.validate_export(selected+b"\n",encode(value))
        value["rejected_orders"][2]["gateway_reason_sha256"]="a"*64
        d=tool.validate_export(selected,encode(value))
        self.assertEqual(len({tool.message(s) for s in (a,b,c,d)}),4)

    def test_row_capacity_bound(self):
        from unittest.mock import patch
        with patch.object(tool,"MAX_ROWS",2):
            with self.assertRaises(ValueError):
                self.admit()


class SignatureTests(unittest.TestCase):
    def setUp(self):
        temp=tempfile.TemporaryDirectory(prefix="apexes-refusal-attest-")
        self.addCleanup(temp.cleanup)
        self.root=Path(temp.name)
        self.selection=self.root/"selection.json"
        self.evidence=self.root/"evidence.json"
        self.private=self.root/"key.pem"
        self.public=self.root/"public.pem"
        self.signature=self.root/"signature.bin"
        self.message=self.root/"message.bin"
        self.selection.write_bytes(encode(selection()))
        self.evidence.write_bytes(encode(evidence(False)))
        self.openssl("genpkey","-algorithm","ED25519","-out",self.private)
        self.openssl("pkey","-in",self.private,"-pubout","-out",self.public)
        self.pin=report_tool.sha(self.openssl("pkey","-pubin","-in",self.public,"-outform","DER"))

    def openssl(self,*args):
        return subprocess.run(["openssl",*map(str,args)],check=True,
                              capture_output=True,timeout=10).stdout

    def args(self,output=None):
        return argparse.Namespace(selection=self.selection,evidence=self.evidence,
            selection_sha256=report_tool.sha(self.selection.read_bytes()),
            evidence_sha256=report_tool.sha(self.evidence.read_bytes()),
            public_key=self.public,signature=self.signature,signer_key_sha256=self.pin,output=output)

    def sign(self):
        prepared=tool.prepare(self.args(self.message))
        self.assertFalse(prepared["signature_verified"])
        self.assertEqual(self.message.stat().st_mode&0o777,0o600)
        self.openssl("pkeyutl","-sign","-rawin","-inkey",self.private,
                     "-in",self.message,"-out",self.signature)
        return prepared

    def test_real_signature_and_retained_private_receipt(self):
        prepared=self.sign()
        path=self.root/"receipt.json"
        verified=tool.verify(self.args(path))
        self.assertTrue(verified["signature_verified"])
        self.assertEqual(verified["statement"],prepared["statement"])
        self.assertEqual(verified["statement"]["reported_exit_code"],2)
        self.assertEqual(verified["message_sha256"],prepared["message_sha256"])
        self.assertEqual(verified["signer_key_sha256"],self.pin)
        self.assertEqual(verified["signature_sha256"],report_tool.sha(self.signature.read_bytes()))
        self.assertEqual(path.read_bytes(),audit.canonical(verified))
        self.assertEqual(path.stat().st_mode&0o777,0o600)

    def test_changed_reason_even_with_new_pin_invalidates_signature(self):
        self.sign()
        changed=evidence(False)
        changed["rejected_orders"][2]["gateway_reason_sha256"]="a"*64
        self.evidence.write_bytes(encode(changed))
        with self.assertRaises(ValueError):
            tool.verify(self.args())

    def test_wrong_selection_or_evidence_pin_refuses_without_output(self):
        self.sign()
        for field in ("selection_sha256","evidence_sha256","signer_key_sha256"):
            output=self.root/"refused.json"
            args=self.args(output)
            setattr(args,field,"0"*64)
            with self.assertRaises(ValueError):
                tool.verify(args)
            self.assertFalse(output.exists())

    def test_signature_cannot_be_reused_for_embedded_report(self):
        self.sign()
        value=evidence(False)
        base=report_tool.validate_export(self.selection.read_bytes(),audit.canonical(value["report"]))
        with self.assertRaises(ValueError):
            audit.verify_signature(report_tool.message(base),self.public.read_bytes(),
                                   self.signature.read_bytes(),self.pin)

    def test_no_overwrite_or_symlink_input(self):
        self.sign()
        with self.assertRaises(OSError):
            tool.prepare(self.args(self.message))
        alias=self.root/"alias.json"
        alias.symlink_to(self.evidence)
        args=self.args()
        args.evidence=alias
        with self.assertRaises(OSError):
            tool.verify(args)
        existing=self.root/"receipt.json"
        existing.write_bytes(b"original")
        with self.assertRaises(OSError):
            tool.verify(self.args(existing))
        self.assertEqual(existing.read_bytes(),b"original")

    def test_real_cli_refusal_sanitized_and_valid_receipt(self):
        self.sign()
        args=self.args()
        cmd=["python3","-B",str(Path(tool.__file__)),"verify",
             "--selection",str(self.selection),"--selection-sha256",args.selection_sha256,
             "--evidence",str(self.evidence),"--evidence-sha256",args.evidence_sha256,
             "--public-key",str(self.public),"--signature",str(self.signature),
             "--signer-key-sha256",self.pin]
        valid=subprocess.run(cmd,capture_output=True,timeout=10)
        self.assertEqual(valid.returncode,0,valid.stderr)
        self.assertTrue(json.loads(valid.stdout)["signature_verified"])
        self.assertNotIn(str(self.root).encode(),valid.stdout)
        cmd[-1]="0"*64
        refused=subprocess.run(cmd,capture_output=True,timeout=10)
        self.assertEqual(refused.returncode,1)
        self.assertEqual(refused.stdout,b"")
        self.assertEqual(refused.stderr,b"Submission refusal attestation refused\n")



    def test_gateway_reason_verified_and_tampering_rejected(self):
        import hashlib
        reason = "Binance API error (-2010): Insufficient balance."
        digest = hashlib.sha256(
            b"apexes-gateway-submission-refusal-v1\0" + reason.encode("utf-8")
        ).hexdigest()
        val = evidence()
        val["rejected_orders"][2]["gateway_reason_sha256"] = digest
        val["rejected_orders"][2]["gateway_reason"] = reason
        statement = tool.validate_export(encode(selection()), encode(val))
        self.assertEqual(statement["rejected_order_count"], 3)
        tampered = evidence()
        tampered["rejected_orders"][2]["gateway_reason_sha256"] = digest
        tampered["rejected_orders"][2]["gateway_reason"] = "tampered"
        with self.assertRaises(ValueError):
            tool.validate_export(encode(selection()), encode(tampered))

if __name__=="__main__":
    unittest.main()
