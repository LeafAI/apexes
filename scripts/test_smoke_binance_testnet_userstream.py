"""Synthetic Spot smoke lifecycle and ambiguous cleanup tests."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import AsyncMock, Mock, patch

import smoke_binance_testnet_userstream as smoke
from test_spot_stream_contract import CLIENT, CANCEL, SELECTED, event, order


class FakeRest:
    def __init__(self, intent, mode="ok"):
        self.intent, self.mode = intent, mode
        self.calls = []
        self.selected = None
        self.cancel = None
        self.state = None
        self.submits = 0

    def __call__(self, method, path, params=None, **kwargs):
        self.calls.append((method, path, params))
        if path == "/api/v3/account":
            return 200, {"canTrade": True}
        if path == "/api/v3/openOrders":
            return 200, [{}] if self.mode == "foreign" else []
        if path == "/api/v3/ticker/price":
            assert kwargs == {"signed": False}
            return 200, {"symbol": "BTCUSDT", "price": "100000"}
        if path == "/api/v3/order/test":
            return (400, {}) if self.mode == "filter" else (200, {})
        if method == "POST":
            self.submits += 1
            saved = json.loads(self.intent.read_bytes())
            self.selected = saved["client_order_id"]
            self.cancel = saved["cancel_client_order_id"]
            assert params["newClientOrderId"] == self.selected
            self.state = "NEW"
            if self.mode == "lost_submit":
                raise TimeoutError("response lost")
            return 200, {"symbol": "BTCUSDT", "clientOrderId": self.selected, "orderId": 123}
        if method == "DELETE":
            assert params["orderId"] == 123 and params["newClientOrderId"] == self.cancel
            self.state = "CANCELED"
            if self.mode == "lost_cancel":
                raise TimeoutError("response lost")
            return 200, {}
        if method == "GET":
            if self.mode == "missing":
                return 400, {"code": -2013}
            if self.state == "CANCELED" and params.get("origClientOrderId") == self.selected:
                return 400, {"code": -2013}
            if self.mode == "fill":
                return 200, order("FILLED", self.selected, "0.001")
            return 200, order(self.state, self.cancel if self.state == "CANCELED" else self.selected)
        raise AssertionError("unexpected request")


class LifecycleTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.intent = Path(temp.name) / "intent.json"

    def stream(self):
        stream = Mock(call=AsyncMock(side_effect=[{}, {"subscriptionId": 7}]),
                      wait_event=AsyncMock())
        return stream

    async def run_case(self, rest, stream):
        with patch.object(smoke.time, "sleep"):
            return await smoke.qualify(rest, stream, "A"*64, "B"*64, self.intent)

    async def test_exact_success_and_lost_cancel_reply(self):
        for mode in ("ok", "lost_cancel"):
            with self.subTest(mode=mode):
                rest, stream = FakeRest(self.intent, mode), self.stream()
                result = await self.run_case(rest, stream)
                self.assertEqual(rest.submits, 1)
                self.assertEqual(rest.state, "CANCELED")
                self.assertTrue(result["terminal_zero_fill_verified"])
                self.assertFalse(result["deployment_authorized"])
                self.assertEqual([x.args[-1] for x in stream.wait_event.call_args_list], ["NEW", "CANCELED"])
                self.assertEqual(self.intent.stat().st_mode & 0o777, 0o600)
                self.assertNotIn("A"*64, self.intent.read_text())
                self.intent.unlink()

    async def test_lost_submit_is_cleaned_but_not_credited(self):
        rest, stream = FakeRest(self.intent, "lost_submit"), self.stream()
        with self.assertRaises(TimeoutError):
            await self.run_case(rest, stream)
        self.assertEqual(rest.submits, 1)
        self.assertEqual(rest.state, "CANCELED")
        self.assertTrue(self.intent.exists())
        stream.wait_event.assert_not_awaited()

    async def test_event_timeout_still_cleans_selected_order(self):
        rest, stream = FakeRest(self.intent), self.stream()
        stream.wait_event.side_effect = TimeoutError("event absent")
        with self.assertRaises(TimeoutError):
            await self.run_case(rest, stream)
        self.assertEqual(rest.state, "CANCELED")
        self.assertEqual(rest.submits, 1)

    async def test_no_submit_on_foreign_orders_or_filter_refusal(self):
        for mode in ("foreign", "filter"):
            rest = FakeRest(self.intent, mode)
            with self.assertRaises(ValueError):
                await self.run_case(rest, self.stream())
            self.assertEqual(rest.submits, 0)
            self.assertFalse(self.intent.exists())

    async def test_existing_intent_refuses_before_order(self):
        self.intent.write_text("preserved")
        rest = FakeRest(self.intent)
        with self.assertRaises(FileExistsError):
            await self.run_case(rest, self.stream())
        self.assertEqual(rest.submits, 0)
        self.assertEqual(self.intent.read_text(), "preserved")

    async def test_fill_and_missing_lookup_do_not_claim_cleanup(self):
        for mode in ("fill", "missing"):
            rest = FakeRest(self.intent, mode)
            with patch("sys.stderr"), self.assertRaises(ValueError):
                await self.run_case(rest, self.stream())
            self.assertEqual(rest.submits, 1)
            self.assertTrue(self.intent.exists())
            self.intent.unlink()

    def test_cancel_identifier_fallback_after_lost_response(self):
        rest = FakeRest(self.intent)
        rest.selected, rest.cancel, rest.state = CLIENT, CANCEL, "CANCELED"
        self.assertEqual(smoke.reconcile(rest, SELECTED, None, CANCEL)[:2], (123, "CANCELED"))
        self.assertEqual(rest.calls[1][2]["origClientOrderId"], CANCEL)


class StreamTests(unittest.IsolatedAsyncioTestCase):
    async def test_cancel_event_correlated_even_if_unrelated_arrives_first(self):
        unrelated = event("CANCELED")
        unrelated["event"]["i"] = 999
        stream = smoke.Stream(Mock(recv=AsyncMock(side_effect=[
            json.dumps(unrelated), json.dumps(event("CANCELED"))])))
        await stream.wait_event(7, SELECTED, 123, "CANCELED")
        self.assertEqual(stream.pending, [unrelated])

    async def test_event_capacity_refuses(self):
        stream = smoke.Stream(Mock(recv=AsyncMock()))
        stream.received = smoke.MAX_EVENTS
        with self.assertRaises(ValueError):
            await stream.receive(smoke.time.monotonic()+1)
        stream.ws.recv.assert_not_awaited()

    async def test_duplicate_json_refused(self):
        stream = smoke.Stream(Mock(recv=AsyncMock(return_value='{"id":1,"id":2}')))
        with self.assertRaises(ValueError):
            await stream.receive(smoke.time.monotonic()+1)


if __name__ == "__main__":
    unittest.main()
