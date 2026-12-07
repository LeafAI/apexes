"""Actual disposable loopback sweeps and private SQLite transaction tests."""
import argparse
from contextlib import closing
from concurrent.futures import ThreadPoolExecutor
import datetime as dt
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

import canary_audit as audit
import collect_fleet_observations as fleet
import record_fleet_incidents as history
from test_collect_fleet_observations import selection, view


class Session:
    def __init__(self, name, mode="paper", network=None):
        self.token = "disposable-fleet-viewer-" + name + "-0123456789"
        self.calls = []
        self.changes = {}
        self.status = 200
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                owner.calls.append((self.path, self.headers.get("Authorization")))
                status = owner.status
                if self.headers.get("Authorization") != "Bearer " + owner.token:
                    status = 401
                now = dt.datetime.now(dt.timezone.utc).isoformat()
                body = audit.canonical(view(owner.selected, observed_at=now,
                                           snapshot_at=now) | owner.changes)
                self.send_response(status)
                self.send_header("Content-Type","application/json")
                self.send_header("Cache-Control","no-store")
                self.send_header("Content-Length",str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self,*args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1",0),Handler)
        self.thread = threading.Thread(target=self.server.serve_forever,kwargs={"poll_interval":.01})
        self.selected = selection(name,mode,network,self.server.server_port)
        self.thread.start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)


class HistoryTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="fleet-history-")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.a, self.b = Session("alpha"), Session("beta","live","testnet")
        self.addCleanup(self.a.close)
        self.addCleanup(self.b.close)
        self.config = self.root/"fleet.json"
        self.raw = audit.canonical({"schema_version":1,"sessions":[self.b.selected,self.a.selected]})
        self.config.write_bytes(self.raw)
        self.args = argparse.Namespace(config=self.config,config_sha256=history.sha(self.raw),
            history=self.root/"incidents.sqlite",head_sha256=None)
        self.env = {x.selected["token_env"]:x.token for x in (self.a,self.b)}

    def record(self):
        return history.record(self.args,lambda args:fleet.collect(args,environment=self.env))

    def inspect(self):
        return history.inspect(self.args)

    def states(self,receipt):
        return {x["session_id"]:(x["health"],x["snapshot"]) for x in receipt["body"]["states"]}

    def test_real_sweeps_persist_independent_health_and_snapshot_transitions(self):
        first=self.record()
        self.assertEqual(self.states(first),{"alpha":("running","fresh_priced"),
                                              "beta":("running","fresh_priced")})
        self.assertEqual(first["body"]["previous_sha256"],history.GENESIS)
        self.assertEqual(len(first["body"]["changes"]),4)
        self.a.changes.update(halted=True,blocks_submissions=True,health_phase="Halted")
        self.b.changes.update(equity_priced=False,equity=None,account_pnl=None,strategy_pnl=None)
        second=self.record()
        self.assertEqual(self.states(second),{"alpha":("halted","fresh_priced"),
                                               "beta":("running","fresh_unpriced")})
        self.assertEqual(second["body"]["previous_sha256"],first["sha256"])
        self.assertEqual(second["body"]["changes"],[
            {"session_id":"alpha","axis":"health","previous":"running","current":"halted"},
            {"session_id":"beta","axis":"snapshot","previous":"fresh_priced","current":"fresh_unpriced"},
        ])
        self.a.status=503
        third=self.record()
        self.assertEqual(self.states(third)["alpha"],("unavailable","unavailable"))
        self.assertEqual(third["body"]["changes"][0]["current"],"unavailable")
        self.assertNotEqual(third["body"]["changes"][0]["current"],"running")
        self.assertEqual(self.record()["body"]["changes"],[])
        self.a.status=200
        self.a.changes.clear()
        fifth=self.record()
        self.assertEqual(self.states(fifth)["alpha"],("running","fresh_priced"))
        self.assertEqual(fifth["body"]["changes"][0]["previous"],"unavailable")
        restored=self.inspect()
        self.assertEqual(restored["sweep_count"],5)
        self.assertEqual(restored["head_sha256"],fifth["sha256"])
        self.assertEqual(restored["sweeps"][0]["body"],first["body"])
        for flag in ("continuous_coverage","independent_custody_verified",
                     "trading_authorization","acknowledgement_authorized"):
            self.assertIs(restored[flag],False)
        wire=audit.canonical(restored)
        for value in (self.a.token,self.b.token,str(self.root),"100.25","strategy_pnl","account_pnl"):
            self.assertNotIn(value.encode(),wire)
        for session in (self.a,self.b):
            self.assertEqual(session.calls,[("/session/observation","Bearer "+session.token)]*5)
        self.assertEqual(self.args.history.stat().st_mode&0o777,0o600)

    def test_unavailable_is_retained_even_for_initial_sweep(self):
        self.a.status=self.b.status=503
        entry=self.record()
        self.assertEqual(self.states(entry),{"alpha":("unavailable","unavailable"),
                                               "beta":("unavailable","unavailable")})
        self.assertEqual(self.inspect()["sweep_count"],1)

    def test_config_change_refuses_before_any_network_request(self):
        self.record()
        self.config.write_bytes(audit.canonical({"schema_version":1,"sessions":[self.a.selected]}))
        self.args.config_sha256=history.sha(self.config.read_bytes())
        with self.assertRaisesRegex(ValueError,"history selection differs"):
            self.record()
        self.assertEqual(len(self.a.calls),1)
        self.assertEqual(len(self.b.calls),1)
        self.config.write_bytes(self.raw)
        self.args.config_sha256=history.sha(self.raw)
        self.assertEqual(self.inspect()["sweep_count"],1)

    def test_transaction_rolls_back_on_collection_failure_or_noncausal_clock(self):
        first=self.record()
        def fail(_args):
            raise ValueError("disposable failure")
        with self.assertRaises(ValueError):
            history.record(self.args,fail)
        with patch.object(history.time,"time_ns",return_value=first["body"]["completed_ns"]):
            with self.assertRaisesRegex(ValueError,"noncausal"):
                history.record(self.args,lambda _:self.fail("network call after clock refusal"))
        self.assertEqual(self.inspect()["head_sha256"],first["sha256"])
        self.assertEqual(self.record()["body"]["sequence"],2)

    def test_gap_detected_without_claiming_continuous_coverage(self):
        first=self.record()
        start=first["body"]["completed_ns"]+history.MAX_GAP_NS+1
        receipt,_=fleet.collect(self.args,environment=self.env)
        with patch.object(history.time,"time_ns",return_value=start):
            second=history.record(self.args,lambda _: (receipt,start+1))
        self.assertTrue(second["body"]["gap_exceeds_30s"])
        self.assertFalse(second["continuous_coverage"])
        self.assertEqual(second["body"]["changes"],[])
        self.assertEqual(self.inspect()["sweep_count"],2)

    def test_history_tampering_and_tail_deletion_detected_with_independent_head(self):
        first=self.record()
        second=self.record()
        self.args.head_sha256=second["sha256"]
        self.assertTrue(self.inspect()["head_pin_matches"])
        with closing(sqlite3.connect(self.args.history)) as connection, connection:
            connection.execute("DELETE FROM sweeps WHERE seq=2")
        with self.assertRaisesRegex(ValueError,"selected history head differs"):
            self.inspect()
        self.args.head_sha256=first["sha256"]
        self.assertEqual(self.inspect()["sweep_count"],1)
        with closing(sqlite3.connect(self.args.history)) as connection, connection:
            connection.execute("UPDATE sweeps SET body=? WHERE seq=1",(b"{}",))
        with self.assertRaisesRegex(ValueError,"digest mismatch"):
            self.inspect()
        with self.assertRaisesRegex(ValueError,"digest mismatch"):
            self.record()
        self.assertEqual(len(self.a.calls),2)

    def test_independent_prior_head_is_compare_and_append_guard(self):
        first=self.record()
        self.args.head_sha256="0"*64
        with self.assertRaisesRegex(ValueError,"selected history head differs"):
            self.record()
        self.assertEqual(len(self.a.calls),1)
        self.args.head_sha256=first["sha256"]
        second=self.record()
        self.assertTrue(second["previous_head_pin_matches"])
        with self.assertRaisesRegex(ValueError,"selected history head differs"):
            self.record()
        self.assertEqual(len(self.a.calls),2)
        self.args.head_sha256=second["sha256"]
        self.assertEqual(self.inspect()["sweep_count"],2)

    def test_actual_process_exit_rolls_back_uncommitted_history(self):
        first=self.record()
        # Terminate a disposable process with a real uncommitted SQLite
        # mutation. Never signal a production process or write its database.
        code = """import os, sqlite3, sys
c=sqlite3.connect(sys.argv[1])
c.execute('PRAGMA journal_mode=DELETE')
c.execute('PRAGMA synchronous=FULL')
c.execute('PRAGMA cache_size=1')
c.execute('BEGIN IMMEDIATE')
c.execute('UPDATE sweeps SET body=? WHERE seq=1',(b'not committed',))
os._exit(73)
"""
        process=subprocess.run(["python3","-B","-c",code,str(self.args.history)],
                               capture_output=True,timeout=5)
        self.assertEqual(process.returncode,73,process.stderr)
        self.args.head_sha256=first["sha256"]
        second=self.record()
        self.assertEqual(second["body"]["sequence"],2)
        self.assertEqual(second["body"]["previous_sha256"],first["sha256"])
        self.args.head_sha256=second["sha256"]
        self.assertEqual(self.inspect()["sweeps"][0]["body"],first["body"])

    def test_rehashed_fabricated_transition_refused_by_replay(self):
        first=self.record()
        changed=first["body"]
        changed["changes"]=[]
        raw=audit.canonical(changed)
        with closing(sqlite3.connect(self.args.history)) as connection, connection:
            connection.execute("UPDATE sweeps SET body=?,digest=?",(raw,history.sha(history.DOMAIN+raw)))
        with self.assertRaisesRegex(ValueError,"chain or transition mismatch"):
            self.inspect()

    def test_limit_refuses_before_network_and_preserves_prior_receipt(self):
        first=self.record()
        with patch.object(history,"MAX_SWEEPS",1):
            with self.assertRaisesRegex(ValueError,"history full"):
                self.record()
            self.assertEqual(self.inspect()["head_sha256"],first["sha256"])
        self.assertEqual(len(self.a.calls),1)

    def test_private_history_file_and_sidecar_refusal(self):
        self.record()
        self.args.history.chmod(0o644)
        with self.assertRaises(ValueError):
            self.inspect()
        self.args.history.chmod(0o600)
        alias=self.root/"alias"
        alias.symlink_to(self.args.history)
        original=self.args.history
        self.args.history=alias
        with self.assertRaises(ValueError):
            self.inspect()
        self.args.history=original
        sidecar=Path(str(original)+"-wal")
        sidecar.write_bytes(b"untrusted")
        with self.assertRaises(ValueError):
            self.inspect()
        sidecar.unlink()
        self.assertEqual(self.inspect()["sweep_count"],1)

    def test_concurrent_collectors_serialize_network_requests_and_chain(self):
        self.record()
        counter=0
        peak=0
        lock=threading.Lock()
        def collect(args):
            nonlocal counter,peak
            with lock:
                counter+=1
                peak=max(peak,counter)
            try:
                time.sleep(.05)
                return fleet.collect(args,environment=self.env)
            finally:
                with lock:
                    counter-=1
        with ThreadPoolExecutor(max_workers=4) as pool:
            results=list(pool.map(lambda _:history.record(self.args,collect),range(4)))
        self.assertEqual(peak,1)
        self.assertEqual(sorted(x["body"]["sequence"] for x in results),[2,3,4,5])
        self.assertEqual(self.inspect()["sweep_count"],5)

    def test_real_cli_record_and_offline_inspect_with_head_pin(self):
        command=["python3","-B",str(Path(history.__file__)),"record",
                 "--config",str(self.config),"--config-sha256",self.args.config_sha256,
                 "--history",str(self.args.history)]
        env=dict(os.environ,**self.env)
        result=subprocess.run(command,capture_output=True,env=env,timeout=10)
        self.assertEqual(result.returncode,0,result.stderr)
        record=json.loads(result.stdout)
        command[3]="inspect"
        command.extend(["--head-sha256",record["sha256"]])
        for token in self.env:
            env.pop(token)
        result=subprocess.run(command,capture_output=True,env=env,timeout=10)
        self.assertEqual(result.returncode,0,result.stderr)
        self.assertTrue(json.loads(result.stdout)["head_pin_matches"])
        command[-1]="0"*64
        result=subprocess.run(command,capture_output=True,env=env,timeout=10)
        self.assertEqual(result.returncode,1)
        self.assertEqual(result.stdout,b"")
        self.assertEqual(result.stderr,b"Fleet incident history refused\n")
        self.assertEqual(len(self.a.calls),1)


class ProjectionTests(unittest.TestCase):
    def test_each_health_projection_and_snapshot_age(self):
        selected=selection()
        cases=[
            ({"halted":True,"blocks_submissions":True,"health_phase":"Halted"},"halted"),
            ({"blocks_submissions":True},"blocked"),
            ({"blocks_submissions":True,"health_phase":"Degraded"},"degraded"),
            ({"blocks_submissions":True,"health_phase":"Initializing"},"initializing"),
            ({"blocks_submissions":True,"health_phase":"Reconciling"},"reconciling"),
            ({"halted":None,"blocks_submissions":None,"health_phase":None},"unknown"),
            ({},"running"),
        ]
        for changes,expected in cases:
            receipt={"config_sha256":"a"*64,"sessions":[history.identity(selected)|
                {"observation":view(selected,**changes),"fresh_at_rollup":True}]}
            state=history.projection(receipt,[selected],"a"*64)[0]
            self.assertEqual(state["health"],expected)
            receipt["sessions"][0]["fresh_at_rollup"]=False
            self.assertEqual(history.projection(receipt,[selected],"a"*64)[0]["snapshot"],"not_fresh")


if __name__=="__main__":
    unittest.main()
