"""Read-only capture tests. No real exchange requests or credentials."""
import argparse
import copy
import hashlib
import hmac
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock
from email.message import Message
from urllib.parse import urlsplit, parse_qs
from urllib.error import HTTPError

import capture_spot_trade_history as capture
import attest_execution_export as attestation
import canary_audit as audit
import review_spot_trade_aggregates as review
from test_review_spot_trade_aggregates import Fixture, FIRST, LAST, WINDOW

KEY = "testkey" * 8
SECRET = "testsecret" * 8


class FakeResponse(io.BytesIO):
    def __init__(self, raw, status=200, mime="application/json", encoding="identity"):
        super().__init__(raw)
        self.status = status
        self.headers = Message()
        self.headers["Content-Type"] = mime
        self.headers["Content-Encoding"] = encoding


class Opener:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.requests = []

    def open(self, request, timeout):
        self.requests.append((request, timeout))
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response


class TransportTests(unittest.TestCase):
    def client(self, *responses, network="testnet"):
        client = capture.Client(network, KEY, SECRET)
        client.opener = Opener(*responses)
        return client

    def test_exact_get_signature_and_server_time(self):
        raw = b" [ ]\n"
        client = self.client(FakeResponse(audit.canonical({"serverTime": LAST})), FakeResponse(raw))
        self.assertEqual(client.trades("BTCUSDT", FIRST, LAST), raw)
        (clock, timeout), (trade, _) = client.opener.requests
        self.assertEqual(clock.full_url, "https://testnet.binance.vision/api/v3/time")
        self.assertIsNone(clock.get_header("X-mbx-apikey"))
        self.assertEqual(timeout, capture.TIMEOUT)
        self.assertEqual(trade.get_method(), "GET")
        self.assertEqual(trade.get_header("X-mbx-apikey"), KEY)
        parts = urlsplit(trade.full_url)
        self.assertEqual(parts.path, "/api/v3/myTrades")
        query, signature = parts.query.rsplit("&signature=", 1)
        self.assertEqual(signature, hmac.new(SECRET.encode(), query.encode(), hashlib.sha256).hexdigest())
        self.assertEqual(parse_qs(query), {"symbol":["BTCUSDT"], "startTime":[str(FIRST)],
            "endTime":[str(LAST-1)], "limit":["1000"], "recvWindow":["5000"], "timestamp":[str(LAST)]})

    def test_fixed_network_and_read_only_paths(self):
        client = self.client(network="mainnet")
        self.assertEqual(client.host, "https://api.binance.com")
        for path, authenticated in (("/api/v3/order", True), ("/api/v3/myTrades", False),
                                     ("/api/v3/time", True), ("https://other.invalid", False)):
            with self.assertRaises(ValueError):
                client.get(path, authenticated=authenticated)
        self.assertEqual(client.opener.requests, [])

    def test_future_interval_no_authenticated_call(self):
        client = self.client(FakeResponse(audit.canonical({"serverTime": FIRST})))
        with self.assertRaises(ValueError):
            client.trades("BTCUSDT", FIRST, LAST)
        self.assertEqual(len(client.opener.requests), 1)

    def test_unusable_clock_and_response_rejected(self):
        for raw in (b'{"serverTime":true}', b'{"serverTime":0}',
                    b'{"serverTime":1,"serverTime":2}', b'{}'):
            client = self.client(FakeResponse(raw))
            with self.assertRaises(ValueError):
                client.server_time()
        client = self.client(FakeResponse(audit.canonical({"serverTime": LAST})))
        with mock.patch.object(capture.time, "monotonic", side_effect=[1, 4]):
            with self.assertRaises(ValueError):
                client.server_time()
        for response in (FakeResponse(b"[]", mime="text/html"), FakeResponse(b"[]", encoding="gzip"),
                         FakeResponse(b"x"*4097), FakeResponse(b"[]", status=201)):
            with self.assertRaises(ValueError):
                self.client(response).get("/api/v3/time")

    def test_http_error_does_not_expose_signed_url_or_body(self):
        error = HTTPError("https://example.invalid?signature=SECRET", 429, "SECRET", {}, io.BytesIO(b"secret"))
        client = self.client(error)
        with self.assertRaisesRegex(ValueError, "^venue HTTP refusal$"):
            client.get("/api/v3/time")
        self.assertTrue(error.fp.closed)

    def test_default_transport_disables_proxy_and_redirect(self):
        client = capture.Client("testnet", KEY, SECRET)
        self.assertTrue(any(isinstance(handler, capture.NoRedirect) for handler in client.opener.handlers))
        self.assertIsNone(capture.NoRedirect().redirect_request(None, None, 302, "", {}, "https://other.invalid"))


class FakeClient:
    def __init__(self, pages):
        self.pages = pages
        self.calls = []

    def trades(self, symbol, first, last):
        self.calls.append((symbol, first, last))
        return self.pages[symbol]


class CaptureTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.fixture = Fixture()
        self.selection, self.report, _, self.pages = self.fixture.encode()
        self.statement = attestation.validate_export(self.selection, self.report)
        self.config = {"schema_version": 1, "network": "testnet",
            "account_scope_sha256": "c"*64,
            "api_key_sha256": capture.credential_digest("testnet", KEY),
            "symbols": ["BTCUSDT", "ETHUSDT"], "window": WINDOW}
        self.client = FakeClient(self.pages)
        self.factory = mock.Mock(return_value=self.client)

    def args(self):
        args = argparse.Namespace(output_dir=self.root / "output")
        for name, raw in (("selection", self.selection), ("report", self.report),
                          ("config", audit.canonical(self.config))):
            path = self.root / (name + ".json")
            path.write_bytes(raw)
            setattr(args, name, path)
            setattr(args, name + "_sha256", attestation.sha(raw))
        return args

    def run_capture(self, args=None, environment=None):
        return capture.run(args or self.args(), environment if environment is not None else
            {capture.KEY_ENV: KEY, capture.SECRET_ENV: SECRET}, self.factory)

    def test_raw_capture_manifest_interoperates_with_existing_reviewer(self):
        self.pages["BTCUSDT"] += b" \n"
        args = self.args()
        self.assertEqual(self.run_capture(args), 0)
        self.factory.assert_called_once_with("testnet", KEY, SECRET)
        self.assertEqual(self.client.calls, [("BTCUSDT", FIRST, LAST), ("ETHUSDT", FIRST, LAST)])
        folder = args.output_dir
        manifest = (folder / "manifest.json").read_bytes()
        result = review.compare(self.selection, self.report, manifest,
                                lambda symbol, _: (folder / (symbol+".json")).read_bytes())
        self.assertTrue(result["aggregate_match"])
        self.assertEqual((folder / "BTCUSDT.json").read_bytes(), self.pages["BTCUSDT"])
        receipt = json.loads((folder / "capture-receipt.json").read_bytes())
        self.assertEqual(receipt["manifest_sha256"], attestation.sha(manifest))
        self.assertEqual(receipt["network"], "testnet")
        self.assertFalse(receipt["venue_coverage_verified"])
        self.assertEqual(folder.stat().st_mode & 0o777, 0o700)
        for path in folder.iterdir():
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            self.assertNotIn(KEY.encode(), path.read_bytes())
            self.assertNotIn(SECRET.encode(), path.read_bytes())

    def test_bad_configuration_refuses_before_credentials_or_requests(self):
        original = copy.deepcopy(self.config)
        for change in ({"network":"other"}, {"network":"https://other.invalid"},
                       {"schema_version":True}, {"symbols":["ETHUSDT","BTCUSDT"]},
                       {"symbols":["BTCUSDT","BTCUSDT"]}, {"symbols":["../BTCUSDT"]},
                       {"symbols":["BTCUSDT"]}, {"window":dict(WINDOW,end_exclusive="2026-12-07T00:00:02Z")},
                       {"api_key_sha256":"invalid"}, {"extra":1}):
            self.config = dict(original, **change)
            with self.assertRaises(ValueError):
                self.run_capture(environment={})
        self.factory.assert_not_called()

    def test_pin_mismatch_or_wrong_credentials_fail_before_requests(self):
        args = self.args()
        args.config_sha256 = "0"*64
        with self.assertRaises(ValueError):
            self.run_capture(args)
        for env in ({}, {capture.KEY_ENV:"wrongkey"*8,capture.SECRET_ENV:SECRET},
                    {capture.KEY_ENV:KEY,capture.SECRET_ENV:KEY}):
            with self.assertRaises(ValueError):
                self.run_capture(environment=env)
        self.factory.assert_not_called()

    def test_no_overwrite_or_partial_publication_on_bad_page(self):
        args = self.args()
        args.output_dir.mkdir()
        marker = args.output_dir / "marker"
        marker.write_text("keep")
        with self.assertRaises(ValueError):
            self.run_capture(args)
        self.factory.assert_not_called()
        self.assertEqual(marker.read_text(), "keep")
        marker.unlink()
        args.output_dir.rmdir()
        self.pages["ETHUSDT"] = b'{"code":-1}'
        with self.assertRaises(ValueError):
            self.run_capture(args)
        self.assertFalse(args.output_dir.exists())

    def test_publication_failure_cleans_only_own_files(self):
        args = self.args()
        original = audit.write_exclusive
        def failing(path, raw):
            if path.name == "capture-receipt.json":
                raise OSError("write failure")
            original(path, raw)
        with mock.patch.object(audit, "write_exclusive", side_effect=failing):
            with self.assertRaises(OSError):
                self.run_capture(args)
        self.assertFalse(args.output_dir.exists())

    def test_output_parent_requires_private_owned_directory(self):
        args = self.args()
        self.root.chmod(0o755)
        with self.assertRaises(ValueError):
            self.run_capture(args)
        self.root.chmod(0o700)
        self.factory.assert_not_called()

    def test_missing_expected_journal_refused(self):
        value = json.loads(self.selection)
        del value["expected_journal_sha256"]
        self.selection = audit.canonical(value)
        with self.assertRaises(ValueError):
            self.run_capture()
        self.factory.assert_not_called()

    def test_network_bound_credential_digest(self):
        self.assertNotEqual(capture.credential_digest("mainnet", KEY), capture.credential_digest("testnet", KEY))
        self.config["network"] = "mainnet"
        with self.assertRaises(ValueError):
            self.run_capture()
        self.factory.assert_not_called()


if __name__ == "__main__":
    unittest.main()
