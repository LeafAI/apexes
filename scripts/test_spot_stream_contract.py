"""Strict selected order tests, with no network."""
from decimal import Decimal
import unittest

import spot_stream_contract as contract

CLIENT = "apexes-smoke-" + "a"*23
CANCEL = "apexes-cancel-" + "b"*22
SELECTED = contract.Selected(CLIENT, Decimal("60000.00"))


def order(status="NEW", client=CLIENT, filled="0"):
    return {"symbol": "BTCUSDT", "clientOrderId": client, "orderId": 123,
            "side": "BUY", "type": "LIMIT", "timeInForce": "GTC",
            "price": "60000.00", "origQty": "0.001", "executedQty": filled,
            "status": status}


def event(status="NEW"):
    return {"subscriptionId": 7, "event": {
        "e": "executionReport", "s": "BTCUSDT", "i": 123, "X": status, "x": status,
        "c": CLIENT if status == "NEW" else CANCEL, "C": CLIENT if status == "CANCELED" else "",
        "S": "BUY", "o": "LIMIT", "f": "GTC", "q": "0.001", "p": "60000.00",
        "z": "0", "l": "0"}}


class ContractTests(unittest.TestCase):
    def test_fixed_price_quantity_bound_and_client_id(self):
        selected = contract.select_price({"symbol": "BTCUSDT", "price": "100000"}, CLIENT)
        self.assertEqual(selected, SELECTED)
        self.assertEqual(len(selected.client_id), 36)
        self.assertEqual(selected.params()["newClientOrderId"], CLIENT)
        self.assertEqual(selected.lookup(), {"symbol": "BTCUSDT", "origClientOrderId": CLIENT})
        for value in ("0", "NaN", "Infinity", "-1", "1e5", "200000", True, 100000):
            with self.subTest(value=value), self.assertRaises(ValueError):
                contract.select_price({"symbol": "BTCUSDT", "price": value}, CLIENT)
        with self.assertRaises(ValueError):
            contract.select_price({"symbol": "ETHUSDT", "price": "100000"}, CLIENT)
        with self.assertRaises(ValueError):
            contract.Selected(CLIENT+"x", Decimal("1"))

    def test_ack_requires_exact_identity_and_integer_order_id(self):
        value = order()
        self.assertEqual(contract.ack(value, SELECTED), 123)
        for field, invalid in (("symbol", "ETHUSDT"), ("clientOrderId", CANCEL),
                               ("orderId", True), ("orderId", "123"), ("orderId", 0)):
            with self.subTest(field=field), self.assertRaises(ValueError):
                contract.ack(dict(value, **{field: invalid}), SELECTED)

    def test_query_requires_exact_parameters_and_accepts_cancel_id(self):
        self.assertEqual(contract.query_order(order("CANCELED", CANCEL), SELECTED, 123, cancel_id=CANCEL),
                         (123, "CANCELED", Decimal(0)))
        for field, invalid in (("symbol", "ETHUSDT"), ("clientOrderId", "other"),
                               ("orderId", 124), ("orderId", True), ("side", "SELL"),
                               ("type", "MARKET"), ("timeInForce", "IOC"), ("price", "60001"),
                               ("origQty", "0.002"), ("executedQty", "0.002"), ("status", "OTHER")):
            with self.subTest(field=field), self.assertRaises(ValueError):
                contract.query_order(dict(order(), **{field: invalid}), SELECTED, 123, cancel_id=CANCEL)
        self.assertEqual(contract.query_order(order("FILLED", filled="0.001"), SELECTED)[2],
                         Decimal("0.001"))

    def test_unrelated_events_never_credit_success(self):
        for status in ("NEW", "CANCELED"):
            original = event(status)
            self.assertTrue(contract.event_matches(original, 7, SELECTED, 123, status))
            for field, invalid in (("e", "other"), ("s", "ETHUSDT"), ("i", 124), ("i", True),
                                   ("X", "FILLED"), ("x", "TRADE"),
                                   ("C" if status == "CANCELED" else "c", "other")):
                changed = {"subscriptionId": 7, "event": dict(original["event"], **{field: invalid})}
                self.assertFalse(contract.event_matches(changed, 7, SELECTED, 123, status))
            for subscription in (8, True, "7"):
                self.assertFalse(contract.event_matches(dict(original, subscriptionId=subscription),
                                                       7, SELECTED, 123, status))

    def test_selected_event_refuses_quantity_price_or_fills(self):
        for field, invalid in (("q", "0.002"), ("p", "1"), ("z", "0.0001"), ("l", "0.0001"),
                               ("S", "SELL"), ("o", "MARKET"), ("f", "IOC")):
            value = event("CANCELED")
            value["event"][field] = invalid
            with self.subTest(field=field), self.assertRaises(ValueError):
                contract.event_matches(value, 7, SELECTED, 123, "CANCELED")


if __name__ == "__main__":
    unittest.main()
