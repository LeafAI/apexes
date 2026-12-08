"""Bounded exact partition capture and replay tests (no venue credentials)."""
import argparse
import copy
import hashlib
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import attest_execution_export as attestation
import attest_spot_trade_review as signed
import canary_audit as audit
import capture_spot_trade_history as capture
import review_spot_trade_aggregates as aggregate
import review_spot_trade_identities as identity
from test_review_spot_trade_aggregates import FIRST, LAST, WINDOW, trade
from test_review_spot_trade_identities import Fixture
from test_capture_spot_trade_history import KEY, SECRET


def configuration():
    return {"schema_version": 1, "network": "testnet",
            "account_scope_sha256": "c"*64,
            "api_key_sha256": capture.credential_digest("testnet", KEY),
            "symbols": ["BTCUSDT", "ETHUSDT"], "window": WINDOW,
            "partition_saturated_pages": True}


class Client:
    def __init__(self, rows):
        self.rows = rows
        self.calls = []

    def trades(self, symbol, first, last):
        self.calls.append((symbol, first, last))
        return audit.canonical([row for row in self.rows[symbol]
                                if first <= row["time"] < last][:aggregate.PAGE_LIMIT])


def fixture_inputs():
    fixture = Fixture()
    # Exact selected local and venue time at the split boundary.
    middle = FIRST + (LAST-FIRST)//2
    fixture.pages["BTCUSDT"][1]["time"] = middle
    fixture.evidence["trades"][1]["filled_at"] = "2026-12-07T00:00:00.500Z"
    selection, report, evidence, _, _ = fixture.encode_all()
    statement = attestation.validate_export(selection, report)
    return fixture, selection, report, evidence, statement


def partition_fixture():
    fixture, selection, report, evidence, statement = fixture_inputs()
    client = Client(fixture.pages)
    # Small limit gives one saturated parent but two exact non-saturated
    # children, without manufacturing a thousand local journal rows.
    with patch.object(aggregate, "PAGE_LIMIT", 2):
        manifest, pages = capture.capture(configuration(), statement, client)
    # Reconstruct using the native endpoint limit so reviewer admission
    # and all CLI processes use the same real production query shape.
    for row in manifest["captures"]:
        row["limit"] = 1000
    return selection, report, evidence, manifest, pages, client


def reviews(selection, report, evidence, manifest, pages):
    raw = audit.canonical(manifest)
    loader = lambda key, _: pages[key]
    a = aggregate.compare(selection, report, raw, loader)
    i = identity.compare(selection, report, evidence, raw, loader)
    return a, i


class PartitionTests(unittest.TestCase):
    def test_adaptive_exact_boundary_and_independent_symbol_scope(self):
        selection, report, evidence, manifest, pages, client = partition_fixture()
        middle = FIRST + (LAST-FIRST)//2
        self.assertEqual(client.calls, [("BTCUSDT", FIRST, LAST),
            ("BTCUSDT", FIRST, middle), ("BTCUSDT", middle, LAST),
            ("ETHUSDT", FIRST, LAST)])
        self.assertEqual(manifest["schema_version"], 2)
        self.assertEqual(set(pages), {f"BTCUSDT.{FIRST}.{middle-1}",
            f"BTCUSDT.{middle}.{LAST-1}", f"ETHUSDT.{FIRST}.{LAST-1}"})
        a, i = reviews(selection, report, evidence, manifest, pages)
        self.assertTrue(a["aggregate_match"])
        self.assertTrue(i["selected_trade_identity_match"])
        self.assertEqual(i["matched_count"], 3)
        self.assertEqual(a["captures"], i["captures"])
        self.assertEqual(i["captures"][1]["start_time_ms"], middle)
        self.assertFalse(i["venue_coverage_verified"])
        self.assertFalse(i["external_exchange_reconciled"])

    def test_native_saturation_splits_and_never_retains_parent_bytes(self):
        _, _, _, _, statement = fixture_inputs()
        rows = {"BTCUSDT": [dict(trade(number=i), time=FIRST+i%2*500)
                            for i in range(1000)], "ETHUSDT": []}
        client = Client(rows)
        manifest, pages = capture.capture(configuration(), statement, client)
        self.assertEqual(len(client.calls), 4)
        self.assertEqual(len(pages), 3)
        self.assertEqual(sum(len(audit.parse(raw, aggregate.MAX_PAGE_BYTES))
                             for raw in pages.values()), 1000)
        self.assertTrue(all(len(audit.parse(raw, aggregate.MAX_PAGE_BYTES)) < 1000
                            for raw in pages.values()))
        self.assertFalse(any(row["symbol"] == "BTCUSDT" and
            row["start_time_ms"] == FIRST and row["end_time_ms_inclusive"] == LAST-1
            for row in manifest["captures"]))

    def test_saturated_parent_observations_must_reappear_unchanged(self):
        fixture,_,_,_,statement = fixture_inputs()
        class Inconsistent(Client):
            def __init__(self, rows, mode):
                super().__init__(rows)
                self.mode = mode
            def trades(self, symbol, first, last):
                raw = super().trades(symbol, first, last)
                if symbol == "BTCUSDT" and first == FIRST and last < LAST:
                    page = audit.parse(raw, aggregate.MAX_PAGE_BYTES)
                    if self.mode == "missing":
                        page.clear()
                    else:
                        page[0]["price"] = "101"
                    return audit.canonical(page)
                return raw
        for mode, reason in (("missing", "missing from retained"),
                             ("changed", "differs from saturated parent")):
            with patch.object(aggregate, "PAGE_LIMIT", 2):
                with self.assertRaisesRegex(ValueError, reason):
                    capture.capture(configuration(), statement, Inconsistent(fixture.pages, mode))

    def test_saturated_parent_rejects_duplicate_or_invalid_wire_rows(self):
        _,_,_,_,statement = fixture_inputs()
        rows = {"BTCUSDT": [trade(number=1), trade(number=1)], "ETHUSDT": []}
        with patch.object(aggregate, "PAGE_LIMIT", 2):
            client = Client(rows)
            with self.assertRaisesRegex(ValueError, "duplicate venue"):
                capture.capture(configuration(), statement, client)
        self.assertEqual(client.calls, [("BTCUSDT", FIRST, LAST)])

    def test_agent_configuration_preserves_explicit_partition_selection(self):
        _,_,_,_,statement = fixture_inputs()
        cfg = dict(configuration(), schema_version=2, signing="ed25519_agent",
                   agent_key_sha256="d"*64)
        admitted = capture.selection_config(audit.canonical(cfg), statement)
        self.assertEqual(admitted, cfg)

    def test_legacy_default_refuses_saturation_without_subdivision(self):
        _, _, _, _, statement = fixture_inputs()
        cfg = configuration()
        del cfg["partition_saturated_pages"]
        client = Client({"BTCUSDT": [trade(number=i) for i in range(1000)],
                         "ETHUSDT": []})
        with self.assertRaises(ValueError):
            capture.capture(cfg, statement, client)
        self.assertEqual(client.calls, [("BTCUSDT", FIRST, LAST)])

    def test_single_millisecond_saturation_refused_never_invents_coverage(self):
        _, _, _, _, statement = fixture_inputs()
        client = Client({"BTCUSDT": [trade(number=i) for i in range(1000)],
                         "ETHUSDT": []})
        with self.assertRaisesRegex(ValueError, "single-millisecond"):
            capture.capture(configuration(), statement, client)
        self.assertIn(("BTCUSDT", FIRST, FIRST+1), client.calls)
        self.assertLess(len(client.calls), 20)

    def test_request_and_retained_partition_budgets(self):
        _, _, _, _, statement = fixture_inputs()
        rows = {"BTCUSDT": [dict(trade(number=i), time=FIRST+i%2*500)
                            for i in range(1000)], "ETHUSDT": []}
        for name, limit in (("MAX_CAPTURE_REQUESTS", 2), ("MAX_CAPTURES", 1)):
            module = capture if name == "MAX_CAPTURE_REQUESTS" else aggregate
            with patch.object(module, name, limit):
                client = Client(rows)
                with self.assertRaises(ValueError):
                    capture.capture(configuration(), statement, client)
                self.assertLessEqual(len(client.calls), 3)

    def test_gap_overlap_duplicate_interval_missing_edge_refused_before_reads(self):
        a, b, e, manifest, pages, _ = partition_fixture()
        for mutate in (
            lambda m: m["captures"][1].update(start_time_ms=FIRST+501),
            lambda m: m["captures"][1].update(start_time_ms=FIRST+499),
            lambda m: m["captures"].append(copy.deepcopy(m["captures"][0])),
            lambda m: m["captures"].pop(0),
            lambda m: m["captures"][2].update(end_time_ms_inclusive=LAST-2),
            lambda m: m["captures"][0].update(start_time_ms=True),
            lambda m: m["captures"][0].update(endpoint="/api/v3/order"),
            lambda m: m.update(schema_version=1),
        ):
            bad = copy.deepcopy(manifest)
            mutate(bad)
            def unread(*_):
                self.fail("invalid manifest attempted to read capture")
            raw = audit.canonical(bad)
            with self.assertRaises(ValueError):
                aggregate.compare(a,b,raw,unread)
            with self.assertRaises(ValueError):
                identity.compare(a,b,e,raw,unread)

    def test_same_trade_id_in_distinct_partitions_rejected_even_if_economics_match(self):
        a,b,e,m,pages,_ = partition_fixture()
        second = m["captures"][1]
        key = aggregate.capture_key(m, second)
        rows = audit.parse(pages[key], aggregate.MAX_PAGE_BYTES)
        rows[0]["id"] = 1
        pages[key] = audit.canonical(rows)
        second["response_sha256"] = attestation.sha(pages[key])
        for compare in (lambda: aggregate.compare(a,b,audit.canonical(m),lambda k,_:pages[k]),
                        lambda: identity.compare(a,b,e,audit.canonical(m),lambda k,_:pages[k])):
            with self.assertRaisesRegex(ValueError,"duplicate venue trade ID"):
                compare()

    def test_retained_wrong_boundary_or_digest_rejected(self):
        a,b,e,m,pages,_ = partition_fixture()
        row = m["captures"][1]
        key = aggregate.capture_key(m,row)
        original = pages[key]
        pages[key] += b" "
        with self.assertRaisesRegex(ValueError,"digest mismatch"):
            reviews(a,b,e,m,pages)
        rows = audit.parse(original,aggregate.MAX_PAGE_BYTES)
        rows[0]["time"] = FIRST+499
        pages[key] = audit.canonical(rows)
        row["response_sha256"] = attestation.sha(pages[key])
        with self.assertRaisesRegex(ValueError,"outside selected window"):
            reviews(a,b,e,m,pages)

    def test_total_retained_byte_and_row_caps_apply_to_capture_and_reviewer(self):
        a,b,e,m,pages,_ = partition_fixture()
        fixture,_,_,_,statement = fixture_inputs()
        for name,limit in (("MAX_CAPTURE_BYTES",1),("MAX_RETAINED_TRADES",2)):
            with patch.object(aggregate,name,limit):
                with self.assertRaises(ValueError):
                    reviews(a,b,e,m,pages)
                with self.assertRaises(ValueError):
                    capture.capture(configuration(),statement,Client(fixture.pages))

    def test_opt_in_validation_and_safe_filename(self):
        _,_,_,_,statement = fixture_inputs()
        for value in (1,"true",None):
            config = dict(configuration(),partition_saturated_pages=value)
            with self.assertRaises(ValueError):
                capture.selection_config(audit.canonical(config),statement)
        self.assertTrue(capture.selection_config(audit.canonical(configuration()),
                         statement)["partition_saturated_pages"])
        for name in ("../BTCUSDT","BTCUSDT.01.2","BTCUSDT.1.2.json","BTCUSDT/1/2"):
            with self.assertRaises(ValueError):
                aggregate.capture_filename(name)

    def test_reordered_manifest_is_reviewed_in_deterministic_partition_order(self):
        a,b,e,m,pages,_ = partition_fixture()
        expected_a,expected_i = reviews(a,b,e,m,pages)
        m["captures"].reverse()
        actual_a,actual_i = reviews(a,b,e,m,pages)
        self.assertEqual(expected_a["captures"],actual_a["captures"])
        self.assertEqual(expected_i["captures"],actual_i["captures"])
        self.assertTrue(actual_i["selected_trade_identity_match"])
        self.assertNotEqual(expected_i["manifest_sha256"],actual_i["manifest_sha256"])


class CliTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.a,self.b,self.e,self.m,self.pages,_ = partition_fixture()

    def file(self,name,raw):
        path = self.root/name
        path.write_bytes(raw)
        return path

    def test_publish_review_cli_and_detached_signature_replay_exact_partition_files(self):
        cfg = audit.canonical(configuration())
        folder = self.root/"captures"
        capture.publish(folder,cfg,self.m,self.pages)
        for key,raw in self.pages.items():
            self.assertEqual((folder/aggregate.capture_filename(key)).read_bytes(),raw)
        receipt = audit.parse((folder/"capture-receipt.json").read_bytes(),8192)
        self.assertEqual(receipt["capture_count"],3)
        self.assertFalse(receipt["venue_coverage_verified"])
        inputs = {"selection":self.file("selection.json",self.a),
                  "report":self.file("report.json",self.b),
                  "trade-evidence":self.file("evidence.json",self.e),
                  "manifest":folder/"manifest.json"}
        def cmd(script, *extra, names=tuple(inputs)):
            result = ["python3","-B",str(Path(capture.__file__).parent/script),*extra]
            for name in names:
                path=inputs[name]
                result.extend(("--"+name,str(path),"--"+name+"-sha256",
                               attestation.sha(path.read_bytes())))
            return result+["--capture-dir",str(folder)]
        def checked(command,code=0):
            result=subprocess.run(command,capture_output=True,timeout=15)
            self.assertEqual(result.returncode,code,result.stderr)
            return result.stdout
        aggregate_out=self.root/"aggregate.json"
        checked(cmd("review_spot_trade_aggregates.py",names=("selection","report","manifest"))
                +["--output",str(aggregate_out)])
        self.assertTrue(audit.parse(aggregate_out.read_bytes(),65536)["aggregate_match"])
        identity_out=self.root/"identity.json"
        checked(cmd("review_spot_trade_identities.py")+["--output",str(identity_out)])
        result=audit.parse(identity_out.read_bytes(),65536)
        self.assertEqual(result["matched_count"],3)
        inputs["review"]=identity_out
        names=tuple(inputs)
        message=self.root/"message.bin"
        checked(cmd("attest_spot_trade_review.py","prepare",names=names)
                +["--output",str(message)])
        private,public,signature=(self.root/name for name in ("key.pem","public.pem","signature.bin"))
        checked(["openssl","genpkey","-algorithm","ED25519","-out",str(private)])
        checked(["openssl","pkey","-in",str(private),"-pubout","-out",str(public)])
        der=checked(["openssl","pkey","-pubin","-in",str(public),"-outform","DER"])
        checked(["openssl","pkeyutl","-sign","-inkey",str(private),"-rawin",
                 "-in",str(message),"-out",str(signature)])
        verify=cmd("attest_spot_trade_review.py","verify",names=names)+[
            "--public-key",str(public),"--signature",str(signature),
            "--signer-key-sha256",hashlib.sha256(der).hexdigest()]
        proof=audit.parse(checked(verify),65536)
        self.assertTrue(proof["signature_verified"])
        self.assertEqual(proof["statement"]["captures"],result["captures"])
        self.assertFalse(proof["statement"]["venue_coverage_verified"])
        # Byte alteration of an individual partition invalidates the replay.
        path=folder/aggregate.capture_filename(next(iter(self.pages)))
        path.write_bytes(path.read_bytes()+b" ")
        checked(verify,1)

    def test_run_refuses_unfillable_partition_without_publishing_any_artifact(self):
        cfg=configuration()
        config=self.file("config.json",audit.canonical(cfg))
        selection=self.file("selection.json",self.a)
        report=self.file("report.json",self.b)
        args=argparse.Namespace(config=config,selection=selection,report=report,
                                output_dir=self.root/"out")
        for name in ("config","selection","report"):
            setattr(args,name+"_sha256",attestation.sha(getattr(args,name).read_bytes()))
        client=Client({"BTCUSDT":[trade(number=i) for i in range(1000)],"ETHUSDT":[]})
        with self.assertRaisesRegex(ValueError,"single-millisecond"):
            capture.run(args,{capture.KEY_ENV:KEY,capture.SECRET_ENV:SECRET},
                        lambda *_:client)
        self.assertFalse(args.output_dir.exists())


if __name__ == "__main__":
    unittest.main()
