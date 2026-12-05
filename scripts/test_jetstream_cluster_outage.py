"""Fail-closed contracts for selected complete-cluster outage evidence."""
import asyncio
import copy
import hashlib
import json
from pathlib import Path
import signal
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from nats.js.errors import FetchTimeoutError
import qualify_jetstream_cluster_outage as drill
import review_jetstream_cluster_outage as review


def message(seq, deliveries=1):
    return {"sequence": seq, "message_id": drill.identity(seq),
            "payload_sha256": drill.digest(seq), "deliveries": deliveries}


def publication(seq, duplicate=False):
    return {"sequence": seq, "duplicate": duplicate}


def state(count, floor, pending):
    return {"messages": count, "first_sequence": 1, "last_sequence": count,
            "stream": {"leader": "node-0", "followers": ["node-1", "node-2"]},
            "consumer": {"leader": "node-1", "followers": ["node-0", "node-2"],
                         "ack_floor": floor, "ack_pending": pending, "unconsumed": 0}}


def receipt():
    return {"schema_version": 1, "kind": "synthetic_jetstream_cluster_outage",
            "server": drill.SERVER, "client": drill.CLIENT, "nodes": list(drill.NODES),
            "required_quiescence_ms": drill.QUIESCENCE_MS,
            "quiescent_ns": drill.QUIESCENCE_MS * 1_000_000 + 1,
            "outage": {"signal_dispatch_ns": 10, "terminated": [
                {"node": node, "signal": "SIGKILL"} for node in drill.NODES]},
            "before": {"publications": [publication(i) for i in (1, 2, 3)],
                       "acked": [message(1), message(2)], "pending": message(3),
                       "state": state(3, 2, 1)},
            "after": {"recovered": state(3, 2, 1), "duplicates": [
                publication(1, True), publication(3, True)], "fresh": publication(4),
                "redelivered": message(3, 2), "last": message(4), "final": state(4, 4, 0),
                "replayed": [message(i) for i in (1, 2, 3, 4)]},
            **{claim: False for claim in drill.CLAIMS}}


class ReceiptTests(unittest.TestCase):
    def test_exact_contract(self):
        result = review.review(receipt())
        self.assertEqual(result["replayed_sequences"], [1, 2, 3, 4])
        self.assertEqual(result["redelivered_sequence"], 3)
        self.assertEqual(result["duplicate_publish_sequences"], [1, 3])
        self.assertIs(result["independent_execution_verified"], False)
        for claim in drill.CLAIMS:
            self.assertIs(result[claim], False)

    def reject(self, path, replacement):
        value = receipt()
        target = value
        for key in path[:-1]:
            target = target[key]
        target[path[-1]] = replacement
        with self.assertRaises(ValueError):
            review.review(value)

    def test_exact_role_membership_and_claims(self):
        for path, value in [
            (("schema_version",), True), (("kind",), "other"), (("server",), "other"),
            (("nodes",), ["node-0", "node-1", "node-1"]),
            (("required_quiescence_ms",), 0), (("quiescent_ns",), 999_999_999),
            (("outage", "signal_dispatch_ns"), -1),
        ]:
            with self.subTest(path=path):
                self.reject(path, value)
        for claim in drill.CLAIMS:
            with self.subTest(claim=claim):
                self.reject((claim,), True)

    def test_all_three_actual_kills_required(self):
        self.reject(("outage", "terminated"), receipt()["outage"]["terminated"][:2])
        self.reject(("outage", "terminated", 1, "node"), "node-0")
        self.reject(("outage", "terminated", 2, "signal"), "SIGTERM")

    def test_current_replica_identity_at_every_boundary(self):
        for phase in (("before", "state"), ("after", "recovered"), ("after", "final")):
            for role in ("stream", "consumer"):
                with self.subTest(phase=phase, role=role):
                    self.reject((*phase, role, "leader"), "unknown")
                    self.reject((*phase, role, "followers"), ["node-0", "node-0"])

    def test_exact_durable_cursor_and_message_counts(self):
        for path, value in [
            (("after", "recovered", "consumer", "ack_floor"), 0),
            (("after", "recovered", "consumer", "ack_pending"), 0),
            (("after", "recovered", "consumer", "unconsumed"), 1),
            (("after", "recovered", "messages"), 2),
            (("after", "final", "last_sequence"), 5),
            (("after", "final", "consumer", "ack_pending"), 1),
            (("before", "state", "messages"), True),
        ]:
            with self.subTest(path=path):
                self.reject(path, value)

    def test_publish_and_replay_identity(self):
        self.reject(("after", "duplicates", 0, "duplicate"), False)
        self.reject(("after", "fresh", "sequence"), 5)
        self.reject(("after", "redelivered", "deliveries"), 1)
        self.reject(("after", "redelivered", "deliveries"), 21)
        self.reject(("after", "replayed", 2, "payload_sha256"), "0"*64)
        self.reject(("after", "replayed", 1, "message_id"), "other")
        self.reject(("after", "replayed", 0, "deliveries"), 2)
        self.reject(("after", "replayed"), [message(i) for i in (1, 3, 2, 4)])

    def test_unknown_fields_and_missing_fields(self):
        for field in ("before", "after", "outage"):
            value = receipt()
            value[field]["extra"] = True
            with self.subTest(field=field), self.assertRaises(ValueError):
                review.review(value)
        value = receipt()
        del value["after"]["fresh"]
        with self.assertRaises(ValueError):
            review.review(value)

    def test_selected_digest_and_exact_bytes(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "outage.json"
            raw = json.dumps(receipt()).encode()
            path.write_bytes(raw)
            digest = hashlib.sha256(raw).hexdigest()
            result = review.selected(directory, digest)
            self.assertEqual(result["receipt_sha256"], digest)
            self.assertTrue(result["selected_receipt_bytes_verified"])
            path.write_bytes(raw+b" ")
            with self.assertRaises(ValueError):
                review.selected(directory, digest)
            with self.assertRaises(ValueError):
                review.selected(directory, "A"*64)

    def test_duplicate_json_keys_and_floats_refused(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "outage.json"
            for raw in (b'{"a":1,"a":2}', b'{"schema_version":1.0}', b'{"a":NaN}'):
                path.write_bytes(raw)
                with self.subTest(raw=raw), self.assertRaises(ValueError):
                    review.selected(directory, hashlib.sha256(raw).hexdigest())

    def test_symlink_and_hardlink_refused(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "outage.json"
            original = root / "original.json"
            raw = json.dumps(receipt()).encode()
            original.write_bytes(raw)
            digest = hashlib.sha256(raw).hexdigest()
            path.symlink_to(original)
            with self.assertRaises((ValueError, OSError)):
                review.selected(root, digest)
            path.unlink()
            path.hardlink_to(original)
            with self.assertRaises((ValueError, OSError)):
                review.selected(root, digest)


class LivePredicateTests(unittest.TestCase):
    def cluster(self):
        return SimpleNamespace(leader="node-0", replicas=[
            SimpleNamespace(name="node-1", current=True, offline=False),
            SimpleNamespace(name="node-2", current=True, offline=False)])

    def test_stream_config_and_current_replicas(self):
        info = SimpleNamespace(config=drill.stream_config(), cluster=self.cluster(),
                               state=SimpleNamespace(messages=3, first_seq=1, last_seq=3))
        self.assertTrue(drill.stream_matches(info, 3))
        for field, wrong in (("num_replicas", 1), ("max_msgs", 32),
                             ("duplicate_window", 30), ("subjects", ["wrong"])):
            altered = copy.deepcopy(info)
            setattr(altered.config, field, wrong)
            with self.subTest(field=field):
                self.assertFalse(drill.stream_matches(altered, 3))
        info.cluster.replicas[0].current = False
        self.assertFalse(drill.stream_matches(info, 3))

    def test_consumer_config_and_pending_boundary(self):
        info = SimpleNamespace(name=drill.DURABLE, stream_name=drill.STREAM,
                               config=drill.consumer_config(drill.DURABLE), cluster=self.cluster(),
                               ack_floor=SimpleNamespace(stream_seq=2),
                               num_ack_pending=1, num_pending=0)
        self.assertTrue(drill.consumer_matches(info, drill.DURABLE, 2, 1, 0))
        for field, wrong in (("num_replicas", 1), ("max_ack_pending", 3),
                             ("ack_wait", 1), ("filter_subject", "wrong")):
            altered = copy.deepcopy(info)
            setattr(altered.config, field, wrong)
            with self.subTest(field=field):
                self.assertFalse(drill.consumer_matches(altered, drill.DURABLE, 2, 1, 0))
        info.num_ack_pending = 0
        self.assertFalse(drill.consumer_matches(info, drill.DURABLE, 2, 1, 0))

    def test_all_kill_signals_dispatched_before_wait(self):
        events = []
        class Child:
            def __init__(self, node):
                self.node = node
            def poll(self):
                return None
            def kill(self):
                events.append(("kill", self.node))
            def wait(self, timeout):
                events.append(("wait", self.node))
                return -signal.SIGKILL
        processes = {node: Child(node) for node in drill.NODES}
        result = drill.kill_all(processes)
        self.assertEqual(events, [(action, node) for action in ("kill", "wait")
                                  for node in drill.NODES])
        self.assertEqual(result["terminated"], [{"node": n, "signal": "SIGKILL"}
                                                for n in drill.NODES])
        with self.assertRaises(ValueError):
            drill.kill_all({"node-0": processes["node-0"]})


class CallbackTests(unittest.IsolatedAsyncioTestCase):
    async def test_stage_timeout_reports_fixed_context_without_secret(self):
        operation = AsyncMock(side_effect=asyncio.TimeoutError("private URL"))
        with self.assertRaisesRegex(drill.StageFailure, "^fetch outage-worker sequence 3: TimeoutError$"):
            await drill.stage("fetch outage-worker sequence 3", operation())
        operation.assert_awaited_once()

    async def test_stage_preserves_contract_failure_and_cancellation(self):
        for error in (ValueError("bad cursor"), asyncio.CancelledError()):
            operation = AsyncMock(side_effect=error)
            with self.assertRaises(type(error)):
                await drill.stage("fixed stage", operation())
        self.assertEqual(await drill.stage("fixed stage", AsyncMock(return_value=7)()), 7)

    async def test_observation_failure_has_boundary_context(self):
        operation = AsyncMock()
        predicate = lambda _: False
        with patch.object(drill.replicas, "wait_for", AsyncMock(
                side_effect=RuntimeError("private endpoint"))) as poll:
            with self.assertRaisesRegex(drill.StageFailure, "^retained stream count 3: RuntimeError$"):
                await drill.observe("retained stream count 3", operation, predicate)
            poll.assert_awaited_once_with(operation, predicate, "retained stream count 3")

    async def test_observation_preserves_result(self):
        result = object()
        with patch.object(drill.replicas, "wait_for", AsyncMock(return_value=result)):
            self.assertIs(await drill.observe("metadata leader", AsyncMock(), bool), result)

    async def test_recovered_state_must_precede_publish_or_reprovision(self):
        js = SimpleNamespace(publish=AsyncMock(), add_stream=AsyncMock(), add_consumer=AsyncMock())
        with patch.object(drill, "snapshot", AsyncMock(side_effect=ValueError("bad cursor"))):
            with self.assertRaises(ValueError):
                await drill.after_outage(js)
        js.publish.assert_not_awaited()
        js.add_stream.assert_not_awaited()
        js.add_consumer.assert_not_awaited()

    async def test_unexpected_acknowledged_delivery_refused(self):
        sub = SimpleNamespace(fetch=AsyncMock(return_value=[object()]))
        with self.assertRaises(ValueError):
            await drill.empty(sub)
        sub.fetch.side_effect = FetchTimeoutError()
        await drill.empty(sub)

    async def test_message_requires_exact_header_payload_and_consumer(self):
        msg = SimpleNamespace(subject=drill.SUBJECT, data=drill.body(3),
                              headers={"Nats-Msg-Id": drill.identity(3),
                                       "Nats-Expected-Stream": drill.STREAM},
                              metadata=SimpleNamespace(stream=drill.STREAM, consumer=drill.DURABLE,
                                  sequence=SimpleNamespace(stream=3, consumer=4), num_delivered=2))
        sub = SimpleNamespace(fetch=AsyncMock(return_value=[msg]))
        _, row = await drill.fetch(sub, 3, drill.DURABLE, redelivered=True)
        self.assertEqual(row, message(3, 2))
        for target, field, value in ((msg, "data", b"wrong"), (msg, "headers", {}),
                                     (msg.metadata, "consumer", "other"),
                                     (msg.metadata, "num_delivered", 1)):
            old = getattr(target, field)
            setattr(target, field, value)
            with self.subTest(field=field), self.assertRaises(ValueError):
                await drill.fetch(sub, 3, drill.DURABLE, redelivered=True)
            setattr(target, field, old)


if __name__ == "__main__":
    unittest.main()
