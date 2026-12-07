import datetime as dt
import json
import os
from pathlib import Path
import subprocess
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import canary_audit as audit
import attest_execution_export as attestation
import collect_fleet_observations as fleet


NOW = fleet.instant("2026-12-07T12:00:00Z")


def selection(sid="alpha", mode="paper", network=None, port=8765):
    return {"session_id": sid, "mode": mode, "network": network,
            "endpoint": f"http://127.0.0.1:{port}/session/observation",
            "token_env": "APEXES_FLEET_TOKEN_" + sid.upper()}


def view(selected, **changes):
    return {"schema_version": 1, **{k: selected[k] for k in ("session_id", "mode", "network")},
            "strategy": "drift", "equity_currency": "USDT",
            "observed_at": "2026-12-07T12:00:00Z",
            "snapshot_at": "2026-12-07T11:59:59Z", "snapshot_state": "fresh",
            "halted": False, "blocks_submissions": False, "health_phase": "Running",
            "equity_priced": True, "equity": "100.25", "account_pnl": "-0.25",
            "strategy_pnl": "0.125", **changes}


def decoded(selected, **changes):
    return fleet.decode(audit.canonical(view(selected, **changes)), selected, NOW)


class AdmissionTests(unittest.TestCase):
    def test_scope_and_duplicate_selections(self):
        a, b = selection(), selection("beta", port=8766)
        raw = lambda rows: audit.canonical({"schema_version": 1, "sessions": rows})
        self.assertEqual(fleet.config(raw([b, a])), [a, b])
        for changed in (
            dict(b, session_id="alpha"), dict(b, endpoint=a["endpoint"]),
            dict(b, token_env=a["token_env"]), dict(b, mode="live"),
            dict(b, network="mainnet"), dict(b, endpoint="http://example.com:443/session/observation"),
            dict(b, endpoint="https://example.com:443/session/observation?secret=1"),
            dict(b, endpoint="https://user@example.com:443/session/observation"),
        ):
            with self.subTest(changed=changed), self.assertRaises((ValueError, fleet.relay.Refused)):
                fleet.config(raw([a, changed]))

    def test_https_remote_and_literal_loopback_only(self):
        self.assertEqual(fleet.endpoint("https://host.example:443/session/observation"),
                         ("https", "host.example", 443))
        self.assertEqual(fleet.endpoint("http://[::1]:8765/session/observation"),
                         ("http", "::1", 8765))
        for endpoint in ("http://localhost:8765/session/observation",
                         "https://host.example/session/observation",
                         "https://host.example:443/session/ws",
                         "https://host.example:443/session/observation#"):
            with self.assertRaises(ValueError):
                fleet.endpoint(endpoint)

    def test_strict_observation_scope_and_values(self):
        s = selection()
        self.assertEqual(decoded(s)["equity"], "100.25")
        for change in (
            {"session_id": "wrong"}, {"network": "testnet"}, {"mode": "live"},
            {"schema_version": True}, {"equity": 100.25}, {"equity": "1e3"},
            {"account_pnl": "NaN"}, {"equity_currency": "usdt"},
            {"equity_priced": False}, {"halted": True}, {"health_phase": "Degraded"},
            {"extra": 1}, {"snapshot_state": "stale"}, {"snapshot_state": "future"},
            {"observed_at": "2026-12-07T12:00:00.000000001Z"},
            {"observed_at": "2026-12-07T11:59:54.999999999Z"},
        ):
            with self.subTest(change=change), self.assertRaises((ValueError, fleet.relay.Refused)):
                decoded(s, **change)

    def test_nanosecond_freshness_and_unknown_values(self):
        s = selection()
        self.assertEqual(decoded(s, snapshot_at="2026-12-07T11:59:55Z")["snapshot_state"], "fresh")
        for state, ts in (("stale", "2026-12-07T11:59:54.999999999Z"),
                          ("future", "2026-12-07T12:00:00.000000001Z"),
                          ("closed", "2026-12-07T11:59:59Z")):
            r = decoded(s, snapshot_state=state, snapshot_at=ts, equity_priced=False,
                        equity=None, account_pnl=None, strategy_pnl=None)
            self.assertFalse(r["equity_priced"])
        r = decoded(s, equity_priced=False, equity_currency=None, equity=None,
                    account_pnl=None, strategy_pnl=None, halted=None, blocks_submissions=None,
                    health_phase=None)
        self.assertIsNone(r["halted"])


class RollupTests(unittest.TestCase):
    def test_currency_network_mode_and_missing_component(self):
        selected = [selection("a"), selection("b", port=8766),
                    selection("c", "live", "testnet", 8767),
                    selection("d", "live", "mainnet", 8768),
                    selection("e", port=8769)]
        values = [decoded(selected[0]), decoded(selected[1], account_pnl=None),
                  decoded(selected[2], equity="5"), decoded(selected[3], equity="6"),
                  decoded(selected[4], equity_currency="EURC", equity="7")]
        result = fleet.rollup(selected, values, NOW)
        totals = {(r["mode"], r["network"], r["currency"]): r for r in result["subtotals"]}
        paper = totals["paper", None, "USDT"]
        self.assertEqual(paper["equity"], "200.5")
        self.assertIsNone(paper["account_pnl"])
        self.assertEqual(paper["strategy_pnl"], "0.25")
        self.assertEqual(totals["live", "testnet", "USDT"]["equity"], "5")
        self.assertEqual(totals["live", "mainnet", "USDT"]["equity"], "6")
        self.assertEqual(totals["paper", None, "EURC"]["equity"], "7")
        self.assertFalse(result["account_overlap_independently_verified"])
        self.assertFalse(result["trading_authorization"])

    def test_expiry_at_completion_and_omission_counts(self):
        a, b, c = selection(), selection("beta", port=8766), selection("gamma", port=8767)
        rows = [decoded(a, snapshot_at="2026-12-07T11:59:55Z"),
                decoded(b, equity_priced=False, equity=None, account_pnl=None,
                        strategy_pnl=None, halted=True, blocks_submissions=True, health_phase="Halted"),
                None]
        result = fleet.rollup([a,b,c], rows, NOW+1)
        self.assertEqual(result["counts"]["fresh_priced"], 0)
        self.assertEqual(result["counts"]["unknown_health"], 1)
        self.assertEqual(result["counts"]["halted"], 1)
        self.assertEqual(result["subtotals"][0]["omitted"], 2)
        self.assertIsNone(result["subtotals"][0]["equity"])
        self.assertIsNone(result["sessions"][0]["observation"]["equity"])
        result = fleet.rollup([a,b,c], rows, NOW + fleet.AGE + 1)
        self.assertEqual(result["counts"]["unavailable"], 3)
        self.assertEqual(result["subtotals"], [])

    def test_exact_signed_decimal_sum_without_rounding(self):
        a,b = selection(), selection("beta", port=8766)
        rows = [decoded(a, equity="79228162514264337593543950335",
                        account_pnl="-0.0000000000000000000000000001"),
                decoded(b, equity="0.0000000000000000000000000001",
                        account_pnl="0.0000000000000000000000000002")]
        total = fleet.rollup([a,b],rows,NOW)["subtotals"][0]
        self.assertEqual(total["equity"], "79228162514264337593543950335.0000000000000000000000000001")
        self.assertEqual(total["account_pnl"], "0.0000000000000000000000000001")


class TransportTests(unittest.TestCase):
    def setUp(self):
        self.calls = []
        self.response_status = 200
        self.response_cache = "no-store"
        self.response_raw = None
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                owner.calls.append((self.path, self.headers.get("Authorization")))
                self.send_response(owner.response_status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Cache-Control", owner.response_cache)
                if owner.response_status == 302:
                    self.send_header("Location", "/other")
                self.end_headers()
                now = dt.datetime.now(dt.timezone.utc).isoformat()
                raw = owner.response_raw or audit.canonical(
                    view(owner.selected, observed_at=now, snapshot_at=now))
                self.wfile.write(raw)

            def log_message(self, *_args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1",0),Handler)
        self.thread = threading.Thread(target=self.server.serve_forever,daemon=True)
        self.thread.start()
        self.selected = selection(port=self.server.server_port)
        self.token = "test-viewer-token-0123456789"

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()

    def test_actual_get_and_bearer(self):
        r = fleet.fetch(self.selected,self.token)
        self.assertEqual(r["session_id"],"alpha")
        self.assertEqual(self.calls,[("/session/observation","Bearer "+self.token)])

    def test_no_redirect_or_cached_response_or_oversized_body(self):
        for status, cache, raw in ((302,"no-store",None),(200,"public",None),
                                    (200,"no-store",b"x"*(fleet.MAX_RESPONSE+1))):
            self.response_status, self.response_cache, self.response_raw = status,cache,raw
            self.assertIsNone(fleet.collect_one(self.selected,self.token,fleet.fetch))
        self.assertTrue(all(path=="/session/observation" for path,_ in self.calls))

    def test_real_cli_exit_status_and_no_secret_output(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)/"fleet.json"
            raw = audit.canonical({"schema_version":1,"sessions":[self.selected]})
            path.write_bytes(raw)
            env = dict(os.environ, **{self.selected["token_env"]:self.token})
            cmd = ["python3","-B",str(Path(fleet.__file__)),"--config",str(path),
                   "--config-sha256",attestation.sha(raw)]
            result = subprocess.run(cmd,env=env,capture_output=True,timeout=10)
            self.assertEqual(result.returncode,0,result.stderr)
            self.assertNotIn(self.token.encode(),result.stdout)
            self.assertEqual(json.loads(result.stdout)["counts"]["fresh_priced"],1)
            self.response_status=503
            result = subprocess.run(cmd,env=env,capture_output=True,timeout=10)
            self.assertEqual(result.returncode,2)
            self.assertEqual(json.loads(result.stdout)["counts"]["unavailable"],1)
            env.pop(self.selected["token_env"])
            result = subprocess.run(cmd,env=env,capture_output=True,timeout=10)
            self.assertEqual(result.returncode,1)
            self.assertEqual(result.stdout,b"")


if __name__ == "__main__":
    unittest.main()
