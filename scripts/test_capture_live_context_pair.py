"""Offline operator campaign; pinned synthetic subprocess, no real credentials."""
import argparse
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock
import warnings

import canary_audit as audit
import capture_live_context_pair as capture
import review_context_qualification as review
from test_review_context_qualification import fixture


class FakeCluster:
    entered = []
    exited = []

    def __init__(self, root, bindir, name):
        self.socket = root / (name + "-sock")
        self.socket.mkdir(mode=0o700)

    def __enter__(self):
        self.entered.append(self.socket)
        return self

    def __exit__(self, *_):
        self.exited.append(self.socket)


def fake_binary(mode="complete", real_psql=None):
    envelopes = dict((p, fixture(p)[1]) for _, p in capture.PRODUCTS)
    return ("#!" + sys.executable + "\nmode = " + repr(mode) + "\npsql = "
            + repr(str(real_psql) if real_psql else None) + "\nenvelopes = "
            + repr(envelopes) + "\nsources = " + repr(capture.RULE_SOURCES) + """
import datetime, hashlib, json, os, pathlib, subprocess, sys, urllib.parse
assert sys.argv[1] == '--mainnet-read-only'
args = dict(zip(sys.argv[2::2], sys.argv[3::2]))
assert set(args) == {'--selection','--selection-sha256','--current-rule-response'}
selection = pathlib.Path(args['--selection']).read_bytes()
assert hashlib.sha256(selection).hexdigest() == args['--selection-sha256']
instrument = json.loads(selection)['instrument']
product = instrument['asset_class']
prefix = 'spot' if product == 'Spot' else 'usdm'
expected_env = {'PATH','LC_ALL','TZ','APEXES_CONTEXT_QUALIFICATION_POSTGRES_URL',
                'APEXES_CONTEXT_QUALIFICATION_API_KEY','APEXES_CONTEXT_QUALIFICATION_API_SECRET'}
assert set(os.environ) == expected_env, set(os.environ)
assert os.environ['APEXES_CONTEXT_QUALIFICATION_API_KEY'] == prefix + '-fixture-key'
assert os.environ['APEXES_CONTEXT_QUALIFICATION_API_SECRET'] == prefix + '-fixture-secret'
u = urllib.parse.urlparse(os.environ['APEXES_CONTEXT_QUALIFICATION_POSTGRES_URL'])
sock = urllib.parse.parse_qs(u.query)['host'][0]
assert u.username == 'qualification' and u.path == '/postgres'
assert pathlib.Path(sock).is_dir()
if psql:
    q = [psql,'-X','-qAt','-h',sock,'-U','qualification','-d','postgres','-v','ON_ERROR_STOP=1']
    observed = subprocess.check_output(q + ['-c', "SELECT current_database(), current_user, current_setting('listen_addresses'), count(*) FROM pg_class WHERE relname='campaign_probe'"], text=True).strip()
    assert observed == 'postgres|qualification||0', observed
    subprocess.run(q + ['-c','CREATE TABLE campaign_probe(id int)'], check=True)
if mode == 'refusal' and prefix == 'usdm':
    print('usdm-fixture-secret', file=sys.stderr)
    print('usdm-fixture-key')
    sys.exit(1)
if mode == 'timeout' and prefix == 'usdm':
    import time
    time.sleep(30)
if mode == 'huge' and prefix == 'usdm':
    print('x' * (9 * 1024 * 1024))
    sys.exit(0)
env = envelopes[product]
r = env['receipt']
env['selection_sha256'] = args['--selection-sha256']
instant = datetime.datetime.now(datetime.timezone.utc).isoformat().replace('+00:00','Z')
r.update(started_at=instant,finished_at=instant)
c = r['best_joint_callback']
c.update(decision_at=instant,fee_observed_at=instant,depth_observed_at=instant)
if product == 'Perpetual':
    c.update(funding_received_at=instant,funding_boundary='2099-01-01T00:00:00Z')
row = {'symbol':'BTCUSDT','status':'TRADING','baseAsset':'BTC','quoteAsset':'USDT',
       'filters':[{'filterType':'PRICE_FILTER','tickSize':'0.01'},
                  {'filterType':'LOT_SIZE','stepSize':'0.001','minQty':'0.001','maxQty':'20'}]}
if product=='Spot':
    row['isSpotTradingAllowed']=True
else:
    row.update(pair='BTCUSDT',contractType='PERPETUAL',marginAsset='USDT')
if prefix=='usdm':
    if mode=='wrong_rule_tick':
        row['filters'][0]['tickSize']='0.02'
    if mode=='wrong_rule_status':
        row['status']='BREAK'
    if mode=='wrong_rule_product':
        row['contractType']='CURRENT_QUARTER'
    if mode=='duplicate_rule_filter':
        row['filters'].append(dict(row['filters'][0]))
rows = [row,row] if mode=='duplicate_rule_row' and prefix=='usdm' else [row]
raw = json.dumps({'symbols':rows},sort_keys=True).encode()
pathlib.Path(args['--current-rule-response']).write_bytes(raw)
env['current_rules'] = {
    'source':sources[product],'symbol':'BTCUSDT','asset_class':product,
    'base_currency':'BTC','quote_currency':'USDT','requested_at':instant,
    'received_at':instant,'payload_sha256':hashlib.sha256(raw).hexdigest(),
    'price_tick':'0.01','quantity_step':'0.001','min_quantity':'0.001','max_quantity':'20'}
if mode in ('capital', 'capital_partial', 'capital_private'):
    r['schema_version']=2
    c['capital_view']={
        'kind':'spot_venue_only' if product=='Spot' else 'usdm_margin_venue_only',
        'wallet_requested_at':instant,'wallet_received_at':instant,
        'local_ledger_available':False,'local_reservations_available':False,
        'local_allocations_qualified':False}
    if mode=='capital_partial' and prefix=='usdm':
        c['capital_view']=None
        r.update(complete_selected_source_observation=False,termination='market_timeout')
    if mode=='capital_private' and prefix=='usdm':
        c['capital_view']['private_amount']='usdm-fixture-secret'
if mode=='tampered' and prefix=='usdm':
    env['current_rules']['payload_sha256']='0'*64
if mode=='private_field' and prefix=='usdm':
    r['private_balance']='usdm-fixture-secret'
if mode=='legacy' and prefix=='usdm':
    env.pop('current_rules')
if mode=='partial' and prefix=='usdm':
    r.update(complete_selected_source_observation=False,termination='market_timeout',valid_top_of_book_seen=False)
print(json.dumps(env,sort_keys=True))
sys.exit(2 if mode in ('partial','capital_partial') and prefix=='usdm' else 0)
""")


class CaptureTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.pg = self.root / "pg"
        self.pg.mkdir()
        for name in ("initdb", "pg_ctl"):
            p = self.pg / name
            p.write_text("#!/bin/sh\nexit 1\n")
            p.chmod(0o700)
        self.args = argparse.Namespace(mainnet_read_only=True, revision="a" * 40,
                                       pg_bindir=self.pg, output=self.root / "evidence")
        for prefix, product in capture.PRODUCTS:
            selected, _ = fixture(product)
            raw = audit.canonical(selected)
            path = self.root / f"{prefix}.json"
            path.write_bytes(raw)
            setattr(self.args, prefix + "_selection", path)
            setattr(self.args, prefix + "_selection_sha256", review.digest(raw))
        self.set_binary()
        self.prompts = []
        FakeCluster.entered = []
        FakeCluster.exited = []

    def set_binary(self, mode="complete", real_psql=None):
        self.args.binary = self.root / "qualifier"
        self.args.binary.write_text(fake_binary(mode, real_psql))
        self.args.binary.chmod(0o700)
        self.args.binary_sha256 = review.digest(self.args.binary.read_bytes())

    def credentials(self, prefix):
        self.prompts.append(prefix)
        return prefix + "-fixture-key", prefix + "-fixture-secret"

    def run_capture(self):
        with mock.patch.object(capture, "Cluster", FakeCluster):
            return capture.capture(self.args, self.credentials, allow_test_root=True)

    def check_no_secret(self):
        for path in self.args.output.iterdir():
            raw = path.read_bytes()
            self.assertNotIn(b"fixture-key", raw)
            self.assertNotIn(b"fixture-secret", raw)
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        self.assertEqual(self.args.output.stat().st_mode & 0o777, 0o700)

    def test_complete_campaign_copies_binary_and_inputs_and_retains_original_bytes(self):
        with mock.patch.dict(os.environ, {"DATABASE_URL":"ambient", "HTTPS_PROXY":"ambient",
                                         "LD_PRELOAD":"ambient", "APEXES_CONTEXT_QUALIFICATION_API_KEY":"ambient"}):
            code, raw = self.run_capture()
        self.assertEqual(code, 0, raw)
        self.assertEqual(self.prompts, ["spot", "usdm"])
        self.assertEqual(len(FakeCluster.entered), 2)
        self.assertNotEqual(*FakeCluster.entered)
        self.assertEqual(FakeCluster.entered, FakeCluster.exited)
        self.assertTrue(all(not p.exists() for p in FakeCluster.entered))
        record = json.loads(raw)
        self.assertTrue(record["both_receipts_retained"])
        self.assertTrue(record["both_selected_source_claims_complete"])
        self.assertFalse(record["independent_current_rule_review_completed"])
        for key in capture.LIMITS:
            self.assertIs(record[key], False)
        self.assertEqual(raw, (self.args.output / "capture.json").read_bytes())
        self.assertEqual(len(list(self.args.output.iterdir())), 7)
        for prefix, _ in capture.PRODUCTS:
            for field, filename in (
                ("receipt_sha256", f"{prefix}-receipt.json"),
                ("rule_response_sha256", f"{prefix}-current-exchange-info.json"),
                ("selection_sha256", f"{prefix}-selection.json"),
            ):
                self.assertEqual(record[prefix][field],
                                 review.digest((self.args.output / filename).read_bytes()))
        self.check_no_secret()

    def test_schema_two_capture_retains_capital_claim_and_marks_legacy_unqualified(self):
        self.set_binary("capital")
        code, raw = self.run_capture()
        self.assertEqual(code, 0, raw)
        record = json.loads(raw)
        self.assertTrue(record["both_strategy_capital_view_claims_complete"])
        self.assertFalse(record["local_capital_reconciliation_verified"])
        for prefix, _ in capture.PRODUCTS:
            self.assertEqual(record[prefix]["receipt_schema_version"], 2)
            self.assertTrue(record[prefix]["strategy_capital_view_claim_complete"])
        self.check_no_secret()
        self.args.output = self.root / "legacy-evidence"
        self.set_binary("complete")
        code, raw = self.run_capture()
        self.assertEqual(code, 0, raw)
        self.assertFalse(json.loads(raw)["both_strategy_capital_view_claims_complete"])

    def test_schema_two_partial_and_private_projection_are_not_complete(self):
        self.set_binary("capital_partial")
        code, raw = self.run_capture()
        self.assertEqual(code, 2, raw)
        record = json.loads(raw)
        self.assertFalse(record["both_strategy_capital_view_claims_complete"])
        self.assertEqual(record["usdm"]["outcome"], "partial_claim")
        self.check_no_secret()
        self.args.output = self.root / "private-evidence"
        self.set_binary("capital_private")
        code, raw = self.run_capture()
        self.assertEqual(code, 1, raw)
        self.assertFalse((self.args.output / "usdm-receipt.json").exists())
        self.check_no_secret()

    def test_partial_claim_retained_and_distinguished_from_success(self):
        self.set_binary("partial")
        code, raw = self.run_capture()
        self.assertEqual(code, 2, raw)
        r = json.loads(raw)
        self.assertTrue(r["both_receipts_retained"])
        self.assertFalse(r["both_selected_source_claims_complete"])
        self.assertEqual(r["usdm"]["outcome"], "partial_claim")
        self.assertEqual(r["usdm"]["native_exit_code"], 2)
        self.check_no_secret()

    def test_native_refusal_discarded_and_other_product_preserved(self):
        self.set_binary("refusal")
        code, raw = self.run_capture()
        self.assertEqual(code, 1)
        r = json.loads(raw)
        self.assertEqual(r["spot"]["outcome"], "complete_claim")
        self.assertEqual(r["usdm"]["outcome"], "native_refused")
        self.assertEqual(r["usdm"]["native_exit_code"], 1)
        self.assertFalse(r["both_receipts_retained"])
        self.assertFalse((self.args.output / "usdm-receipt.json").exists())
        self.assertFalse((self.args.output / "usdm-current-exchange-info.json").exists())
        self.check_no_secret()

    def test_timeout_kills_process_and_cleans_both_clusters(self):
        self.set_binary("timeout")
        with mock.patch.object(capture, "MAX_RUNTIME", 0.5):
            code, raw = self.run_capture()
        self.assertEqual(code, 1)
        r = json.loads(raw)
        self.assertEqual(r["usdm"]["outcome"], "timeout")
        self.assertIsNone(r["usdm"]["native_exit_code"])
        self.assertEqual(FakeCluster.entered, FakeCluster.exited)
        self.check_no_secret()

    def test_invalid_receipts_and_overcapacity_refused(self):
        for mode in ("tampered", "private_field", "legacy", "huge",
                     "wrong_rule_tick", "wrong_rule_status", "wrong_rule_product",
                     "duplicate_rule_filter", "duplicate_rule_row"):
            with self.subTest(mode=mode):
                self.args.output = self.root / mode
                self.set_binary(mode)
                code, raw = self.run_capture()
                self.assertEqual(code, 1)
                self.assertFalse(json.loads(raw)["both_receipts_retained"])
                self.assertFalse((self.args.output / "usdm-receipt.json").exists())
                self.check_no_secret()

    def test_wrong_selection_binary_pins_and_no_authorization_refused_before_prompt(self):
        for attr, bad in (("spot_selection_sha256", "f"*64), ("binary_sha256","f"*64),
                          ("revision","master"), ("mainnet_read_only",False)):
            saved = getattr(self.args, attr)
            setattr(self.args, attr, bad)
            with self.subTest(attr=attr), self.assertRaises(ValueError):
                self.run_capture()
            setattr(self.args, attr, saved)
            self.assertEqual(self.prompts, [])
            self.assertFalse(self.args.output.exists())

    def test_existing_destination_and_binary_symlink_never_reused(self):
        self.args.output.mkdir()
        with self.assertRaises(FileExistsError):
            self.run_capture()
        self.assertEqual(self.prompts, [])
        self.args.output.rmdir()
        alias = self.root / "alias"
        alias.symlink_to(self.args.binary)
        self.args.binary = alias
        with self.assertRaises(OSError):
            self.run_capture()
        self.assertEqual(self.prompts, [])
        self.assertFalse(self.args.output.exists())

    def test_requires_unprivileged_operator_and_tty(self):
        with mock.patch.object(capture.os, "geteuid", return_value=0):
            with self.assertRaises(ValueError):
                capture.capture(self.args, self.credentials)
        with mock.patch.object(capture.sys.stdin, "isatty", return_value=False):
            with self.assertRaises(ValueError):
                capture.credentials("spot")
        self.assertEqual(self.prompts, [])

    def test_getpass_echo_fallback_is_refused(self):
        def bad(_):
            warnings.warn("fallback", capture.getpass.GetPassWarning)
            return "should-not-read"
        with mock.patch.object(capture.sys.stdin, "isatty", return_value=True), mock.patch.object(
            capture.getpass, "getpass", side_effect=bad
        ):
            with self.assertRaises(capture.getpass.GetPassWarning):
                capture.credentials("spot")

    @unittest.skipUnless(os.getenv("APEXES_CAPTURE_FIXTURE_PG_BINDIR"), "explicit private PostgreSQL fixture only")
    def test_real_disposable_clusters_are_distinct_and_empty(self):
        self.args.pg_bindir = Path(os.environ["APEXES_CAPTURE_FIXTURE_PG_BINDIR"])
        self.set_binary(real_psql=self.args.pg_bindir / "psql")
        code, raw = capture.capture(self.args, self.credentials)
        self.assertEqual(code, 0, raw)
        self.check_no_secret()


if __name__ == "__main__":
    unittest.main()
