"""Spot launcher regression tests; no real database or exchange calls."""
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

import spot_testnet_preflight as preflight

KEY = "A" * 64
SECRET = "B" * 64
VALID = f"testnet:\n  hmac-sha256:\n    api-key: {KEY}\n    secret-key: {SECRET}\n".encode()


class CredentialTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.path = self.root / "binance.yaml"
        self.path.write_bytes(VALID)
        self.path.chmod(0o600)

    def test_selects_testnet_only_from_single_file(self):
        self.path.write_bytes(VALID + b"mainnet:\n  hmac-sha256:\n    api-key: irrelevant\n")
        self.assertEqual(preflight.credentials(self.path), (KEY, SECRET))

    def test_refuses_incorrect_permissions_and_unsafe_file_types(self):
        for mode in (0o644, 0o400, 0o660, 0o1600):
            self.path.chmod(mode)
            with self.subTest(mode=mode), self.assertRaises(ValueError):
                preflight.credentials(self.path)
        self.path.chmod(0o600)
        alias = self.root / "alias"
        os.link(self.path, alias)
        with self.assertRaises(ValueError):
            preflight.credentials(self.path)
        alias.unlink()
        alias.symlink_to(self.path)
        with self.assertRaises(OSError):
            preflight.credentials(alias)
        alias.unlink()
        os.mkfifo(alias, 0o600)
        with self.assertRaises(ValueError):
            preflight.credentials(alias)
        with self.assertRaises(ValueError):
            preflight.credentials(self.root)
        store = self.root / "store"
        store.mkdir()
        self.path.rename(store / self.path.name)
        alias.unlink()
        alias.symlink_to(store, target_is_directory=True)
        with self.assertRaises(OSError):
            preflight.credentials(alias / self.path.name)

    def test_wrong_owner_refused(self):
        with patch.object(preflight.os, "geteuid", return_value=os.geteuid()+1), self.assertRaises(ValueError):
            preflight.credentials(self.path)

    def test_strict_yaml_and_key_format(self):
        for raw in (b"", b"\xff", b" "*(preflight.MAX_CONFIG+1),
                    VALID.replace(KEY.encode(), b"true"), VALID.replace(KEY.encode(), b"123"),
                    VALID.replace(SECRET.encode(), b"short"),
                    VALID.replace(KEY.encode(), b"'" + KEY.encode()+b" '"),
                    VALID + b"testnet: {}\n",
                    VALID.replace(b"    secret-key:", b"    api-key:"),
                    b"testnet: &ref {hmac-sha256: {api-key: x, secret-key: y}}\nother: *ref\n",
                    b"!!python/object:os.system {}\n",
                    VALID.replace(b"testnet:", b"mainnet:")):
            self.path.write_bytes(raw)
            with self.subTest(raw=raw[:24]), self.assertRaises(ValueError):
                preflight.credentials(self.path)

    def test_same_byte_replacement_refused(self):
        parse = preflight.parse_credentials
        def replace(raw):
            values = parse(raw)
            self.path.rename(self.root / "old")
            self.path.write_bytes(raw)
            self.path.chmod(0o600)
            return values
        with patch.object(preflight, "parse_credentials", side_effect=replace), self.assertRaises(ValueError):
            preflight.credentials(self.path)

    def test_cli_refusal_never_echoes_bad_credentials(self):
        self.path.write_bytes(VALID.replace(SECRET.encode(), b"SECRET_UPSTREAM_VALUE"))
        result = subprocess.run([sys.executable, preflight.__file__, "credentials", str(self.path)],
                                capture_output=True, timeout=5)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stdout, b"")
        self.assertNotIn(b"SECRET_UPSTREAM_VALUE", result.stderr)
        self.assertNotIn(str(self.path).encode(), result.stderr)


class ClockTests(unittest.TestCase):
    def test_midpoint_and_uncertainty(self):
        raw = b'{"serverTime":1000200}'
        self.assertEqual(preflight.evaluate_clock(raw, 200, 1000, 1000.4, 0.4), 0)
        self.assertEqual(preflight.evaluate_clock(b'{"serverTime":999000}', 200, 1000, 1000.4, 0.4), 1200)
        for raw, status, start, end, elapsed in (
                (b'{"serverTime":996100}', 200, 1000, 1000.4, 0.4),
                (raw, 200, 1000, 1001.1, 1.1),
                (raw, 200, 1000, 1000.9, 0.4),
                (raw, 200, 1000, 999, 0.4),
                (raw, 200, float("nan"), 1000, 0),
                (raw, 429, 1000, 1000.4, 0.4)):
            with self.subTest(raw=raw, status=status, elapsed=elapsed), self.assertRaises(ValueError):
                preflight.evaluate_clock(raw, status, start, end, elapsed)

    def test_strict_clock_envelope(self):
        for raw in (b'{"serverTime":true}', b'{"serverTime":1000200.0}', b'{"serverTime":0}',
                    b'{"serverTime":1000200,"serverTime":1000200}', b'{"serverTime":1000200,"extra":1}',
                    b'{"serverTime":NaN}', b'[]', b'\xff', b' '*(preflight.MAX_CLOCK_BODY+1)):
            with self.subTest(raw=raw[:32]), self.assertRaises(ValueError):
                preflight.evaluate_clock(raw, 200, 1000, 1000.4, 0.4)

    def test_clock_sample_closes_connection_without_context_manager(self):
        class Response:
            status = 200
            def read(self, limit):
                self.limit = limit
                return b'{"serverTime":1000200}'
            def close(self):
                self.closed = True
        class Connection:
            def __init__(self, host, port, timeout):
                self.host, self.port, self.timeout = host, port, timeout
                self.closed = False
            def request(self, method, path):
                self.requested = (method, path)
            def getresponse(self):
                self.response = Response()
                return self.response
            def close(self):
                self.closed = True
        connection = None
        def make_connection(*args, **kwargs):
            nonlocal connection
            connection = Connection(*args, **kwargs)
            return connection
        raw_socket = Mock()
        tls_socket = Mock()
        tls_socket.__enter__ = Mock(return_value=tls_socket)
        tls_socket.__exit__ = Mock(return_value=False)
        tls_socket.settimeout = Mock()
        with patch.object(preflight.socket, "create_connection") as connect, \
             patch.object(preflight.http.client, "HTTPSConnection", side_effect=make_connection), \
             patch.object(preflight.time, "time", side_effect=[1000.0, 1000.4]), \
             patch.object(preflight.time, "monotonic", side_effect=[10.0, 10.4]):
            connect.return_value.__enter__.return_value = raw_socket
            context = Mock()
            context.wrap_socket.return_value = tls_socket
            self.assertEqual(preflight.clock_sample("192.0.2.1", context), 0)
        self.assertEqual(connection.requested, ("GET", "/api/v3/time"))
        self.assertTrue(connection.response.closed)
        self.assertTrue(connection.closed)
        self.assertIs(connection.sock, tls_socket)

    def test_address_fallback_and_fixed_host(self):
        rows = [(2, 1, 6, "", ("127.0.0.2", 443)), (2, 1, 6, "", ("127.0.0.1", 443))]
        with patch.object(preflight.socket, "getaddrinfo", return_value=rows) as resolve, \
             patch.object(preflight.ssl, "create_default_context") as context, \
             patch.object(preflight, "clock_sample", side_effect=[OSError("refused"), 42]) as sample:
            self.assertEqual(preflight.clock(), 42)
            resolve.assert_called_once_with(preflight.HOST, 443, preflight.socket.AF_INET,
                                            preflight.socket.SOCK_STREAM)
            self.assertEqual([x.args[0] for x in sample.call_args_list], ["127.0.0.1", "127.0.0.2"])
            self.assertTrue(all(x.args[1] is context.return_value for x in sample.call_args_list))

    def test_deadline_and_address_budget(self):
        rows = [(2, 1, 6, "", (f"127.0.0.{i}", 443)) for i in range(1, 10)]
        with patch.object(preflight.socket, "getaddrinfo", return_value=rows), \
             patch.object(preflight, "clock_sample") as sample, self.assertRaises(ValueError):
            preflight.clock()
        sample.assert_not_called()
        with patch.object(preflight.socket, "getaddrinfo", return_value=rows[:2]), \
             patch.object(preflight, "clock_sample", side_effect=preflight.ClockDeadline("expired")) as sample, \
             self.assertRaises(preflight.ClockDeadline):
            preflight.clock()
        self.assertEqual(sample.call_count, 1)

    def test_worker_timeout_is_refused(self):
        with patch("sys.argv", ["preflight", "clock"]), \
             patch.object(preflight.subprocess, "run", side_effect=subprocess.TimeoutExpired("worker", 37)) as run, \
             patch("sys.stderr"):
            self.assertEqual(preflight.main(), 1)
            self.assertEqual(run.call_args.kwargs["timeout"], preflight.CLOCK_BUDGET+2)


class DatabaseTests(unittest.TestCase):
    def test_default_database_and_role_exact(self):
        with patch.object(preflight, "database_query", return_value="apexes_live:apexes") as query:
            preflight.database_ready()
            self.assertEqual(query.call_args.args[0], "apexes_live")
        for identity in ("apexes:apexes", "apexes_live:postgres", "", "apexes_live:apexes\nextra"):
            with patch.object(preflight, "database_query", return_value=identity), self.assertRaises(ValueError):
                preflight.database_ready()

    def test_database_inventory_is_exact(self):
        for value, expected in (("0", False), ("1", True)):
            with patch.object(preflight, "database_query", return_value=value):
                self.assertIs(preflight.database_exists(), expected)
        with patch.object(preflight, "database_query", return_value="2"), self.assertRaises(ValueError):
            preflight.database_exists()

    def test_ignores_inherited_pg_overrides_and_disables_prompts(self):
        with patch.dict(os.environ, {"PGHOST": "other", "PGDATABASE": "other", "PGSERVICE": "other",
                                     "PGOPTIONS": "-c role=other", "PGPASSWORD": "private"}), \
             patch.object(preflight.subprocess, "run", return_value=Mock(returncode=0, stdout=b"apexes_live:apexes\n")) as run:
            preflight.database_ready()
            args = run.call_args.args[0]
            self.assertEqual(args[args.index("-h")+1], "localhost")
            self.assertEqual(args[args.index("-d")+1], "apexes_live")
            self.assertIn("-X", args)
            self.assertIn("-w", args)
            env = run.call_args.kwargs["env"]
            self.assertNotIn("PGHOST", env)
            self.assertNotIn("PGSERVICE", env)
            self.assertNotIn("PGOPTIONS", env)
            self.assertEqual(env["PGPASSWORD"], "apexes")

    def test_database_creation_requires_absence_and_rechecks(self):
        with patch("sys.argv", ["preflight", "database-create"]), \
             patch.object(preflight, "database_exists", return_value=True), \
             patch.object(preflight, "database_query") as query, patch("sys.stderr"):
            self.assertEqual(preflight.main(), 1)
            query.assert_not_called()
        with patch("sys.argv", ["preflight", "database-create"]), \
             patch.object(preflight, "database_exists", return_value=False), \
             patch.object(preflight, "database_query", return_value="") as query, \
             patch.object(preflight, "database_ready") as ready:
            self.assertEqual(preflight.main(), 0)
            query.assert_called_once_with("postgres", "CREATE DATABASE apexes_live;")
            ready.assert_called_once()


if __name__ == "__main__":
    unittest.main()
