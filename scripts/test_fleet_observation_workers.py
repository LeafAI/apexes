"""Real child-process/HTTP regression tests for bounded fleet sweeps."""
import datetime as dt
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch

import canary_audit as audit
import collect_fleet_observations as fleet
import fleet_observation_workers as workers
from test_collect_fleet_observations import selection, view


class Server:
    def __init__(self, name, slow=False):
        self.calls = []
        self.stop = threading.Event()
        self.slow = slow
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                owner.calls.append((self.path, self.headers.get("Authorization")))
                if owner.slow:
                    # Each byte arrives before the socket timeout. A socket
                    # inactivity timeout is not a whole-response deadline.
                    try:
                        for byte in b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n":
                            self.wfile.write(bytes([byte]))
                            self.wfile.flush()
                            if owner.stop.wait(0.15):
                                return
                    except OSError:
                        return
                    return
                now = dt.datetime.now(dt.timezone.utc).isoformat()
                raw = audit.canonical(view(owner.row, observed_at=now, snapshot_at=now))
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def log_message(self, *_args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.row = selection(name, port=self.server.server_port)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def close(self):
        self.stop.set()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()


class SweepTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.tokens = ["test-token-alpha-0123456789", "test-token-beta-0123456789"]

    def server(self, name, slow=False):
        server = Server(name, slow)
        self.addCleanup(server.close)
        return server

    def selected(self):
        return [selection("alpha", port=8765), selection("beta", port=8766)]

    def fake(self, body):
        path = self.root / "fixture.py"
        path.write_text("import sys, os, json, time\n"
                        "from pathlib import Path\n"
                        "data=json.loads(sys.stdin.buffer.readline())\n"
                        "sid=data['selected']['session_id']\n"
                        "root=Path(__file__).parent\n"
                        "(root/(sid+'.pid')).write_text(str(os.getpid()))\n"
                        "def send(value):\n"
                        "    print(json.dumps(value,sort_keys=True,separators=(',',':')),flush=True)\n"
                        + body)
        return path

    def assert_reaped(self, names=("alpha", "beta")):
        for name in names:
            pid = int((self.root / (name + ".pid")).read_text())
            with self.assertRaises(ProcessLookupError):
                os.kill(pid, 0)

    def test_real_slow_headers_do_not_delay_healthy_peer_beyond_shared_deadline(self):
        slow = self.server("alpha", slow=True)
        healthy = self.server("beta")
        started = time.monotonic()
        rows = workers.collect([slow.row, healthy.row], self.tokens)
        elapsed = time.monotonic() - started
        self.assertIsNone(rows[0])
        self.assertEqual(rows[1]["session_id"], "beta")
        self.assertLess(elapsed, 5.0)
        self.assertGreaterEqual(elapsed, workers.SWEEP_SECONDS - 0.1)
        self.assertEqual(slow.calls, [("/session/observation", "Bearer " + self.tokens[0])])
        self.assertEqual(healthy.calls, [("/session/observation", "Bearer " + self.tokens[1])])
        receipt = fleet.build_receipt([slow.row, healthy.row], rows, time.time_ns(), "a" * 64)
        self.assertEqual(receipt["counts"]["available"], 1)
        self.assertEqual(receipt["counts"]["unavailable"], 1)
        self.assertEqual(receipt["counts"]["fresh_priced"], 1)
        self.assertIsNone(receipt["sessions"][0]["observation"])
        self.assertEqual(receipt["subtotals"][0]["equity"], "100.25")
        self.assertFalse(receipt["trading_authorization"])

    def test_cli_healthy_peer_and_stalled_peer_yield_partial_receipt(self):
        slow = self.server("alpha", slow=True)
        healthy = self.server("beta")
        config = self.root / "fleet.json"
        raw = audit.canonical({"schema_version": 1, "sessions": [slow.row, healthy.row]})
        config.write_bytes(raw)
        env = dict(os.environ)
        for row, token in zip([slow.row, healthy.row], self.tokens, strict=True):
            env[row["token_env"]] = token
        result = subprocess.run([sys.executable, "-B", str(Path(fleet.__file__)),
                                 "--config", str(config), "--config-sha256", fleet.attestation.sha(raw)],
                                env=env, capture_output=True, timeout=8)
        self.assertEqual(result.returncode, 2, result.stderr)
        receipt = json.loads(result.stdout)
        self.assertEqual(receipt["counts"]["available"], 1)
        for token in self.tokens:
            self.assertNotIn(token.encode(), result.stdout + result.stderr)

    def test_no_network_go_before_every_worker_ready(self):
        path = self.fake("""
if sid=='beta':
    sys.exit(1)
send({'ready':True})
if sys.stdin.buffer.readline()==b'go\\n':
    (root/'network').write_text('unexpected')
""")
        with self.assertRaises(ValueError):
            workers.collect(self.selected(), self.tokens, worker_path=path)
        self.assertFalse((self.root / "network").exists())
        self.assert_reaped()

    def test_preflight_stall_kills_all_workers_and_never_releases_go(self):
        path = self.fake("""
if sid=='beta':
    time.sleep(60)
send({'ready':True})
if sys.stdin.buffer.readline()==b'go\\n':
    (root/'network').write_text('unexpected')
""")
        started = time.monotonic()
        with patch.object(workers, "PREFLIGHT_SECONDS", 0.8):
            with self.assertRaises(ValueError):
                workers.collect(self.selected(), self.tokens, worker_path=path)
        self.assertLess(time.monotonic() - started, 3.0)
        self.assertFalse((self.root / "network").exists())
        self.assert_reaped()

    def test_stalled_terminal_worker_is_reaped_and_peer_result_retained(self):
        path = self.fake("""
send({'ready':True})
assert sys.stdin.buffer.readline()==b'go\\n'
if sid=='alpha':
    time.sleep(60)
send({'observation':None})
""")
        started = time.monotonic()
        with patch.object(workers, "SWEEP_SECONDS", 0.7):
            result = workers.collect(self.selected(), self.tokens, worker_path=path)
        self.assertEqual(result, [None, None])
        self.assertLess(time.monotonic() - started, 3.0)
        self.assert_reaped()

    def test_terminal_frame_must_be_followed_by_successful_exit(self):
        path = self.fake("""
send({'ready':True})
assert sys.stdin.buffer.readline()==b'go\\n'
send({'observation':None})
if sid=='alpha':
    time.sleep(60)
sys.exit(7)
""")
        with patch.object(workers, "SWEEP_SECONDS", 0.7):
            result = workers.collect(self.selected(), self.tokens, worker_path=path)
        self.assertEqual(result, [None, None])
        self.assert_reaped()

    def test_worker_protocol_refuses_noncanonical_duplicate_oversize_and_extra_frames(self):
        for bad in (b'{"ready":true, "extra":false}\n',
                    b'{"ready":true,"ready":false}\n',
                    b'{"ready":true}\n{"ready":true}\n',
                    b"x" * (workers.MAX_FRAME + 1),
                    b'{"ready":true}'):
            with self.subTest(bad=bad[:30]):
                path = self.fake("sys.stdout.buffer.write(" + repr(bad) +
                                 ")\nsys.stdout.buffer.flush()\n")
                with self.assertRaises(ValueError):
                    workers.collect(self.selected(), self.tokens, worker_path=path)
                self.assert_reaped()

    def test_malformed_terminal_frame_isolated_from_other_workers(self):
        healthy = self.server("beta")
        # Valid producer response is encoded by the fixture, with current time
        # and the exact selected identity. A malformed sibling cannot poison it.
        path = self.fake("""
send({'ready':True})
assert sys.stdin.buffer.readline()==b'go\\n'
if sid=='alpha':
    print('x'*70000,flush=True)
else:
    import datetime as dt
    now=dt.datetime.now(dt.timezone.utc).isoformat()
    row=data['selected']
    send({'observation':{'schema_version':1,'session_id':sid,'mode':row['mode'],
        'network':row['network'],'strategy':'drift','equity_currency':'USDT',
        'observed_at':now,'snapshot_at':now,'snapshot_state':'fresh','halted':False,
        'blocks_submissions':False,'health_phase':'Running','equity_priced':True,
        'equity':'100.25','account_pnl':'0','strategy_pnl':'0'}})
""")
        rows = workers.collect([self.selected()[0], healthy.row], self.tokens, worker_path=path)
        self.assertIsNone(rows[0])
        self.assertEqual(rows[1]["session_id"], "beta")
        self.assert_reaped()

    def test_worker_does_not_inherit_fleet_tokens_or_keylog_environment(self):
        path = self.fake("""
assert not any(k.startswith('APEXES_FLEET_TOKEN_') for k in os.environ)
assert 'SSLKEYLOGFILE' not in os.environ
assert 'PYTHONPATH' not in os.environ
assert data['token'] not in ' '.join(sys.argv)
assert data['token'].startswith('test-token-'+sid)
send({'ready':True})
assert sys.stdin.buffer.readline()==b'go\\n'
send({'observation':None})
""")
        with patch.dict(os.environ, {"APEXES_FLEET_TOKEN_FOREIGN": "secret-other-token",
                                     "SSLKEYLOGFILE": "should-not-exist",
                                     "PYTHONPATH": "should-not-be-imported"}):
            self.assertEqual(workers.collect(self.selected(), self.tokens, worker_path=path),
                             [None, None])
        self.assert_reaped()

    def test_invalid_or_missing_token_refuses_before_contacting_peers(self):
        a, b = self.server("alpha"), self.server("beta")
        config = self.root / "fleet.json"
        raw = audit.canonical({"schema_version": 1, "sessions": [a.row, b.row]})
        config.write_bytes(raw)
        import argparse
        args = argparse.Namespace(config=config, config_sha256=fleet.attestation.sha(raw))
        for env in ({a.row["token_env"]: self.tokens[0]},
                    {a.row["token_env"]: self.tokens[0], b.row["token_env"]: self.tokens[0]}):
            with self.assertRaises((ValueError, fleet.relay.Refused)):
                fleet.collect(args, env)
        self.assertEqual(a.calls, [])
        self.assertEqual(b.calls, [])

    def test_direct_worker_refuses_missing_go_without_contacting_endpoint(self):
        a = self.server("alpha")
        process = subprocess.Popen([sys.executable, "-I", "-B", str(Path(workers.__file__))],
                                   stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                   stderr=subprocess.PIPE)
        try:
            process.stdin.write(workers.frame({"selected": a.row, "token": self.tokens[0]}))
            process.stdin.flush()
            # The direct worker receives a valid selection but never gets GO.
            output, error = process.communicate(timeout=5)
            self.assertEqual(output, workers.frame(workers.READY))
            self.assertEqual(error, b"")
            self.assertNotEqual(process.returncode, 0)
            self.assertEqual(a.calls, [])
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()

    def test_configuration_and_protocol_size_bounds(self):
        for selected, tokens in (([], []), (self.selected(), self.tokens[:1]),
                                 ([self.selected()[0]] * 17, self.tokens * 8 + [self.tokens[0]])):
            with self.assertRaises(ValueError):
                workers.collect(selected, tokens)
        with self.assertRaises(ValueError):
            workers.frame({"oversize": "x" * workers.MAX_FRAME})


if __name__ == "__main__":
    unittest.main()
