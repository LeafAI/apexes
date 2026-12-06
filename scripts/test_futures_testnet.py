"""Offline tests for the isolated Futures demo preflight."""
from copy import deepcopy
from decimal import Decimal
import io
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import futures_testnet as demo
from spot_testnet_preflight import credentials, parse_credentials

SYMBOL = "BTCUSDT"
CLIENT_ID = "apexes-demo-test-1"
PARAMS = ["--symbol", SYMBOL, "--side", "BUY", "--quantity", "0.001",
          "--price", "80000", "--client-id", CLIENT_ID]
FILTERS = {
    "PRICE_FILTER": {"minPrice": "0.1", "maxPrice": "1000000", "tickSize": "0.1"},
    "LOT_SIZE": {"minQty": "0.001", "maxQty": "10", "stepSize": "0.001"},
    "MIN_NOTIONAL": {"notional": "5"},
}


class FakeReadOnly:
    def __init__(self):
        self.calls = []
        self.mode = False
        self.multi_asset = False
        self.contract = "PERPETUAL"

    def public(self, path, **params):
        self.calls.append(("GET", path, params))
        if path == "/fapi/v1/exchangeInfo":
            return {"symbols": [{"symbol": SYMBOL, "contractType": self.contract,
                "status": "TRADING", "quoteAsset": "USDT", "marginAsset": "USDT",
                "filters": [{"filterType": k, **v} for k, v in FILTERS.items()]}]}
        raise AssertionError("unexpected public endpoint")

    def signed(self, method, path, **params):
        self.calls.append((method, path, params))
        if method == "GET":
            if path == "/fapi/v1/positionSide/dual":
                return {"dualSidePosition": self.mode}
            if path == "/fapi/v1/multiAssetsMargin":
                return {"multiAssetsMargin": self.multi_asset}
            if path == "/fapi/v3/account":
                return {"assets": [{"asset": "USDT", "availableBalance": "123.45"}]}
            if path == "/fapi/v3/positionRisk":
                return []
        if (method, path) == ("POST", "/fapi/v1/order/test"):
            return {}
        raise AssertionError("offline read-only fixture refuses actual order operations")


class Inputs(unittest.TestCase):
    def test_default_is_read_only(self):
        args = demo.parse([])
        self.assertFalse(args.submit_demo or args.cancel_demo or args.test_order)
        self.assertEqual(args.symbol, SYMBOL)

    def test_invalid_arguments_refused(self):
        for argv in (["--strategy", "example.drift"], ["--network", "mainnet"],
                     ["--symbol", "btcusdt"], ["--symbol", "BTCUSD"],
                     ["--side", "BUY"], ["--test-order"],
                     ["--test-order", *PARAMS, "--quantity", "0"],
                     ["--test-order", *PARAMS, "--price", "1e5"],
                     ["--test-order", *PARAMS, "--max-notional", "1001"],
                     ["--query"], ["--test-order", *PARAMS, "--check"]):
            with self.subTest(argv=argv), patch("sys.stderr", io.StringIO()), self.assertRaises(SystemExit):
                demo.parse(argv)

    def test_exact_limit_notional(self):
        args = demo.parse(["--test-order", *PARAMS])
        order, n = demo.build_order(args, FILTERS, Decimal(0))
        self.assertEqual(n, Decimal("80"))
        self.assertEqual(order["positionSide"], "BOTH")
        self.assertEqual(order["quantity"], "0.001")

    def test_off_grid_or_outside_cap_refused(self):
        for key, value in (("quantity", "0.0011"), ("price", "80000.05"),
                           ("price", "0.1"), ("quantity", "1")):
            args = demo.parse(["--test-order", *PARAMS])
            setattr(args, key, value)
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                demo.build_order(args, FILTERS, Decimal(0))

    def test_reduce_only_requires_opposite_position(self):
        args = demo.parse(["--test-order", *PARAMS, "--reduce-only"])
        order, _ = demo.build_order(args, FILTERS, Decimal("-0.001"))
        self.assertEqual(order["reduceOnly"], "true")
        for position in ("0", "0.001", "-0.0001"):
            with self.subTest(position=position), self.assertRaises(ValueError):
                demo.build_order(args, FILTERS, Decimal(position))

    def test_cannot_implicitly_reduce_or_flip(self):
        args = demo.parse(["--test-order", *PARAMS])
        with self.assertRaises(ValueError):
            demo.build_order(args, FILTERS, Decimal("-0.001"))

    def test_decimal_inputs_no_floats_or_exponents(self):
        self.assertEqual(demo.decimal("-0.01", signed=True), Decimal("-0.01"))
        for v in ("NaN", "Infinity", "1e-3", True, "-1", "1." + "0"*19):
            with self.subTest(v=v), self.assertRaises(ValueError):
                demo.decimal(v)

    def test_shell_help_has_no_side_effects(self):
        path = Path(__file__).with_name("run-futures-testnet.sh")
        r = subprocess.run(["bash", str(path), "--help"], capture_output=True, timeout=5)
        self.assertEqual(r.returncode, 0)
        self.assertIn(b"No strategy or mainnet mode", r.stdout)

    def test_spot_only_document_cannot_be_futures_credentials(self):
        raw = b"testnet: {}"
        with self.assertRaises(ValueError):
            parse_credentials(raw, section_name="futures-testnet")

    def test_nonprivate_file_refused(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d)/"demo.yaml"
            p.write_text("futures-testnet: {}")
            p.chmod(0o644)
            with self.assertRaises(ValueError):
                credentials(p, section_name="futures-testnet")


class ReadOnlyTests(unittest.TestCase):
    def test_check_makes_only_reads(self):
        f = FakeReadOnly()
        value = demo.run(demo.parse(["--check"]), f)
        self.assertEqual(value["available_usdt"], "123.45")
        self.assertFalse(value["strategy_launcher_supported"])
        self.assertEqual(value["mutations_submitted"], 0)
        self.assertTrue(all(method == "GET" for method, _, _ in f.calls))

    def test_non_matching_test_order(self):
        f = FakeReadOnly()
        value = demo.run(demo.parse(["--test-order", *PARAMS]), f)
        self.assertTrue(value["test_order_accepted"])
        self.assertFalse(value["matched_order_submitted"])
        self.assertEqual([p for m, p, _ in f.calls if m != "GET"], ["/fapi/v1/order/test"])

    def test_hedge_and_multi_asset_modes_fail_closed(self):
        for field in ("mode", "multi_asset"):
            f = FakeReadOnly()
            setattr(f, field, True)
            with self.subTest(field=field), self.assertRaises(ValueError):
                demo.run(demo.parse(["--test-order", *PARAMS]), f)
            self.assertTrue(all(m == "GET" for m, _, _ in f.calls))

    def test_nonperpetual_contract_refused(self):
        f = FakeReadOnly()
        f.contract = "CURRENT_QUARTER"
        with self.assertRaises(ValueError):
            demo.run(demo.parse(["--check"]), f)

    def test_error_code_does_not_echo_remote_message(self):
        with self.assertRaises(demo.ExchangeError) as error:
            demo.decode_response(b'{"code":-2013,"msg":"opaque detail"}', 400)
        self.assertNotIn("opaque detail", str(error.exception))
        self.assertEqual(error.exception.code, -2013)

    def test_duplicate_fields_and_nonfinite_json_refused(self):
        for raw in (b'{"x":1,"x":2}', b'{"x":NaN}'):
            with self.assertRaises(ValueError):
                demo.decode_response(raw, 200)

    def test_fixed_demo_endpoint_no_override(self):
        self.assertEqual(demo.HOST, "demo-fapi.binance.com")
        self.assertNotIn("/api/v3/time", demo.PUBLIC)
        self.assertNotIn(("POST", "/fapi/v1/leverage"), demo.SIGNED)



class MutationBoundaryTests(unittest.TestCase):
    """All exchange operations here are recorded by an in-memory fake."""
    class Fake(FakeReadOnly):
        def __init__(self):
            super().__init__()
            self.reuse = False
            self.working = False
            self.bad_ack = False
            self.fail_test = False

        def signed(self, method, path, **params):
            if (method, path) == ("GET", "/fapi/v1/openOrders"):
                self.calls.append((method, path, params))
                return [{}] if self.working else []
            if path == "/fapi/v1/order":
                self.calls.append((method, path, params))
                if method == "GET" and not self.reuse:
                    raise demo.ExchangeError(400, -2013)
                if self.bad_ack:
                    return {}
                return {"symbol": SYMBOL, "clientOrderId": CLIENT_ID,
                        "orderId": 1, "status": "CANCELED" if method == "DELETE" else "NEW"}
            if path == "/fapi/v1/order/test" and self.fail_test:
                raise demo.ExchangeError(400, -1013)
            return super().signed(method, path, **params)

    def test_explicit_action_does_not_repeat_mutation(self):
        f = self.Fake()
        r = demo.run(demo.parse(["--submit-demo", *PARAMS]), f)
        self.assertEqual(r["status"], "NEW")
        self.assertEqual([p for m,p,_ in f.calls if m == "POST"],
                         ["/fapi/v1/order/test", "/fapi/v1/order"])

    def test_collision_or_working_orders_stop_before_mutation(self):
        for field in ("reuse", "working", "fail_test"):
            f = self.Fake()
            setattr(f, field, True)
            with self.subTest(field=field), self.assertRaises(ValueError):
                demo.run(demo.parse(["--submit-demo", *PARAMS]), f)
            self.assertFalse(any((m,p) in demo.MUTATIONS for m,p,_ in f.calls))

    def test_invalid_ack_is_uncertain_and_not_retried(self):
        f = self.Fake()
        f.bad_ack = True
        with self.assertRaises(demo.Uncertain):
            demo.run(demo.parse(["--submit-demo", *PARAMS]), f)
        self.assertEqual(sum((m,p) in demo.MUTATIONS for m,p,_ in f.calls), 1)

    def test_query_cancel_can_reconcile_without_entry_admission(self):
        f = self.Fake()
        f.reuse = True
        f.mode = True
        args = ["--client-id", CLIENT_ID]
        self.assertEqual(demo.run(demo.parse(["--query", *args]), f)["status"], "NEW")
        self.assertEqual(demo.run(demo.parse(["--cancel-demo", *args]), f)["status"], "CANCELED")
        self.assertEqual([(m,p) for m,p,_ in f.calls],
                         [("GET","/fapi/v1/order"), ("DELETE","/fapi/v1/order")])


if __name__ == "__main__":
    unittest.main()
