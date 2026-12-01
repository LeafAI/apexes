#!/usr/bin/env python3
"""Deterministic checks for the qualification proxy's fault and evidence gate."""
import json
import unittest
from unittest.mock import MagicMock
from qualify_dex_rpc_reconnect import PROTOCOLS, Proxy


class QualificationTest(unittest.TestCase):
    def test_fault_once_and_evidence_gate(self):
        for protocol, path in PROTOCOLS.items():
            with self.subTest(protocol=protocol):
                self.check_fixture(json.loads(path.read_text()))

    def check_fixture(self, fixture):
        block = fixture["block"]["hash"]
        with Proxy("http://127.0.0.1:1", fixture) as proxy:
            upstream = MagicMock()
            upstream.__enter__.return_value.status = 200
            upstream.__enter__.return_value.read.return_value = b'{"jsonrpc":"2.0","id":1,"result":"ok"}'
            proxy.opener.open = MagicMock(return_value=upstream)

            def send(method, params):
                return proxy.process({"jsonrpc": "2.0", "id": 1, "method": method, "params": params})[0]

            logs = [{"blockHash": block, "address": fixture["log"]["address"], "topics": fixture["log"]["topics"][:1]}]
            decimals = [{"to": fixture["token0"]["address"], "data": "0x313ce567"}, {"blockHash": block, "requireCanonical": True}]
            self.assertEqual(send("eth_getLogs", logs), 200)
            self.assertEqual(send("eth_call", decimals), 503)
            self.assertEqual(send("eth_chainId", []), 200)
            self.assertEqual(send("eth_getLogs", logs), 200)
            self.assertEqual(send("eth_call", decimals), 200)
            with self.assertRaises(ValueError):
                proxy.verify()
            self.assertEqual(send("eth_getLogs", [{**logs[0], "blockHash": "0x" + "b" * 64}]), 200)
            self.assertEqual(proxy.verify()["injected_503"], 1)
            self.assertEqual(proxy.opener.open.call_count, 5)
            with self.assertRaises(ValueError):
                send("eth_sendRawTransaction", [])


if __name__ == "__main__":
    unittest.main()
