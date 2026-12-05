"""Observer boundary tests; network and Rust worker are deliberately mocked."""
import copy
import json
from pathlib import Path
from types import SimpleNamespace as NS
import tempfile
import unittest
from unittest.mock import AsyncMock, patch

import qualify_jetstream_external as producer
from test_review_jetstream_external import fixture, identity
from jetstream_external_manifest import NODES


class ObserverTests(unittest.IsolatedAsyncioTestCase):
    def observer(self):
        # Bypass private bundle loading; all I/O is explicitly mocked.
        obj = object.__new__(producer.Observer)
        obj.manifest, preflight, _ = fixture()
        obj.nodes = obj.manifest["nodes"]
        return obj, preflight

    async def test_preflight_serializes_six_actual_account_snapshots(self):
        obj, expected = self.observer()
        clients = []
        async def connect(node, account):
            record = expected["accounts"][node][account]
            js = NS(account_info=AsyncMock(return_value=NS(**record)))
            clients.append(js)
            return NS(jetstream=lambda **_: js), record["server_id"]
        obj.connect = AsyncMock(side_effect=connect)
        actual = await obj.preflight()
        self.assertEqual(actual, expected)
        self.assertEqual(obj.connect.await_count, 6)
        self.assertTrue(all(js.account_info.await_count == 1 for js in clients))

    async def test_preflight_refuses_account_switch_and_nonempty_scope(self):
        obj, expected = self.observer()
        for failure in ("identity", "counter"):
            async def connect(node, account):
                record = copy.deepcopy(expected["accounts"][node][account])
                if node == "node-1" and account == "mainnet":
                    if failure == "identity":
                        record["server_id"] = identity("D")
                    else:
                        record["storage"] = 1
                js = NS(account_info=AsyncMock(return_value=NS(**record)))
                return NS(jetstream=lambda **_: js), record["server_id"]
            obj.connect = AsyncMock(side_effect=connect)
            with self.assertRaises(RuntimeError):
                await obj.preflight()

    async def test_final_identities_checks_both_accounts_all_brokers(self):
        obj, preflight = self.observer()
        before = preflight["broker_ids"]
        after = {**before, "node-1": identity("D")}
        obj.connect = AsyncMock(side_effect=lambda node, account: (object(), after[node]))
        self.assertEqual(await obj.final_identities(before, "node-1", identity("D")), after)
        self.assertEqual([(call.args[0], call.args[1]) for call in obj.connect.await_args_list],
                         [(node, account) for node in NODES for account in ("testnet", "mainnet")])
        obj.connect = AsyncMock(side_effect=lambda node, account: (
            object(), identity("E") if node == "node-2" and account == "mainnet" else after[node]))
        with self.assertRaises(RuntimeError):
            await obj.final_identities(before, "node-1", identity("D"))
        with self.assertRaises(ValueError):
            await obj.final_identities(before, "node-1", before["node-0"])

    async def test_restart_rejects_any_prior_identity(self):
        obj, preflight = self.observer()
        before = preflight["broker_ids"]
        for reused in before.values():
            obj.connect = AsyncMock(return_value=(object(), reused))
            with self.assertRaises(RuntimeError):
                await obj.restarted("node-0", before)
        client = object()
        obj.connect = AsyncMock(return_value=(client, identity("D")))
        self.assertEqual(await obj.restarted("node-0", before), (client, identity("D")))

    async def test_capture_cursor_uses_metadata_and_independent_leaders(self):
        def cluster(leader):
            return NS(leader=leader, replicas=[NS(name=n, current=True, offline=False)
                                              for n in NODES if n != leader])
        stream = NS(cluster=cluster("node-1"), state=NS(messages=2, first_seq=1, last_seq=2))
        consumer = NS(cluster=cluster("node-2"), ack_floor=NS(stream_seq=1),
                      num_ack_pending=1, num_pending=0)
        js = NS(stream_info=AsyncMock(return_value=stream), consumer_info=AsyncMock(return_value=consumer))
        result = await producer.capture_cursor(js, "stream", "durable", count=2, floor=1,
                                               pending=1, allowed=set(NODES), members=set(NODES))
        self.assertEqual(result, {"messages": 2, "first_sequence": 1, "last_sequence": 2,
                                  "stream_leader": "node-1", "consumer_leader": "node-2",
                                  "ack_floor": 1, "ack_pending": 1, "unconsumed": 0})
        consumer.num_pending = False
        with self.assertRaises(ValueError):
            producer.observe_cursor(stream, consumer, count=2, floor=1, pending=1, allowed=NODES)

    async def test_run_only_writes_success_after_review_and_failed_run_is_single_use(self):
        manifest, preflight, evidence = fixture()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            obj = NS(manifest=manifest, preflight=AsyncMock(return_value=preflight), close=AsyncMock())
            invalid = {**evidence, "rust_worker_passed": False}
            with patch.object(producer, "Observer", return_value=obj), patch.object(
                    producer, "recover", new=AsyncMock(return_value=invalid)) as recover:
                self.assertEqual(await producer.run(root, None, True), preflight)
                self.assertEqual(list(root.iterdir()), [])
                with self.assertRaises(ValueError):
                    await producer.run(root, "worker", False)
                self.assertEqual((root / "qualification-started").read_text(), manifest["run"])
                self.assertEqual(json.loads((root / "qualification-preflight.json").read_text()), preflight)
                self.assertFalse((root / "qualification-evidence.json").exists())
                with self.assertRaises(FileExistsError):
                    await producer.run(root, "worker", False)
                self.assertEqual(recover.await_count, 1)
                self.assertEqual(obj.close.await_count, 3)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with patch.object(producer, "Observer", return_value=obj), patch.object(
                    producer, "recover", new=AsyncMock(return_value=evidence)):
                self.assertEqual(await producer.run(root, "worker", False), evidence)
                self.assertEqual(json.loads((root / "qualification-evidence.json").read_text()), evidence)
                for name in ("qualification-started", "qualification-preflight.json", "qualification-evidence.json"):
                    self.assertEqual((root / name).stat().st_mode & 0o777, 0o600)


if __name__ == "__main__":
    unittest.main()
