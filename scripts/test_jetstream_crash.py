"""Synthetic and adversarial receipt tests; the real broker is tested separately."""
import asyncio
from copy import deepcopy
import hashlib
import io
import json
from pathlib import Path
import signal
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

import qualify_jetstream_crash as drill
import review_jetstream_crash as review


def message(seq, deliveries=1):
    subject, identity, payload = drill.PAYLOADS[seq]
    return {"sequence": seq, "subject": subject, "message_id": identity,
            "payload_sha256": hashlib.sha256(payload).hexdigest(), "deliveries": deliveries}


def state(count, market, audit, pending):
    return {"messages": count, "first_sequence": 1, "last_sequence": count,
            "consumers": {"market-worker": {"ack_floor": market, "ack_pending": pending, "unconsumed": 0},
                          "audit-worker": {"ack_floor": audit, "ack_pending": 0, "unconsumed": 0}}}


def publications(*sequences, duplicate=False):
    return [{"sequence": n, "duplicate": duplicate} for n in sequences]


def fixture():
    early = state(3, 1, 2, 1)
    late = state(5, 5, 4, 0)
    return {"schema_version": 1, "kind": "synthetic_jetstream_process_crash",
            "server": drill.SERVER, "client": drill.CLIENT, "required_quiescence_ms": 500,
            "crashes": [{"signal": "SIGKILL", "quiescent_ns": 501_000_000} for _ in range(2)],
            "first": {"publishes": publications(1, 2, 3), "acked": [message(1), message(2)],
                      "unacked": message(3), "state": deepcopy(early)},
            "second": {"recovered": deepcopy(early), "duplicates": publications(1, 3, duplicate=True),
                       "publishes": publications(4, 5), "acked": [message(4), message(3, 2), message(5)],
                       "state": deepcopy(late), "capacity_refused": True},
            "third": {"recovered": deepcopy(late), "duplicates": publications(2, 5, duplicate=True),
                      "replayed": [message(i) for i in range(1, 6)], "state": deepcopy(late)},
            **{claim: False for claim in review.CLAIMS}}


def encode(value):
    return json.dumps(value, sort_keys=True).encode()


class ContractTests(unittest.TestCase):
    def test_exact_expected_payload_and_replay(self):
        result = review.review(fixture())
        self.assertEqual(result["replayed_sequences"], [1, 2, 3, 4, 5])
        self.assertEqual(result["duplicate_publish_sequences"], [1, 3, 2, 5])
        self.assertEqual(result["redelivered_sequence"], 3)
        self.assertEqual(result["recorded_delivery_count"], 2)
        self.assertEqual(result["crash_count"], 2)
        for flag in (*review.CLAIMS, "independent_execution_verified"):
            self.assertIs(result[flag], False)

    def test_role_version_schema_and_claims(self):
        value = fixture()
        for key in value:
            altered = dict(value)
            del altered[key]
            with self.subTest(key=key), self.assertRaises(ValueError):
                review.review(altered)
        for changes in ({"schema_version": True}, {"client": "nats-py 2.16.0"},
                        {"server": "nats-server: v2.15.2"}, {"extra": True},
                        {"required_quiescence_ms": 499},
                        *({key: True} for key in review.CLAIMS),
                        *({key: 0} for key in review.CLAIMS)):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                review.review(dict(value, **changes))

    def test_quiescence_and_signal_observations(self):
        for changes in ({"signal": "SIGTERM"}, {"quiescent_ns": 499_999_999},
                        {"quiescent_ns": True}, {"quiescent_ns": review.MAX_NS+1},
                        {"quiescent_ns": 500_000_000.0}, {"extra": 1}):
            value = fixture()
            value["crashes"][0].update(changes)
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                review.review(value)
        value = fixture()
        value["crashes"].pop()
        with self.assertRaises(ValueError):
            review.review(value)

    def test_all_state_boundaries_reject_cursor_rollback_and_loss(self):
        for phase, name in (("first", "state"), ("second", "recovered"),
                            ("second", "state"), ("third", "recovered"), ("third", "state")):
            for key in ("messages", "first_sequence", "last_sequence"):
                value = fixture()
                value[phase][name][key] -= 1
                with self.subTest(phase=phase, name=name, key=key), self.assertRaises(ValueError):
                    review.review(value)
            for durable in drill.DURABLES.values():
                for key in ("ack_floor", "ack_pending", "unconsumed"):
                    value = fixture()
                    value[phase][name]["consumers"][durable][key] += 1
                    with self.subTest(phase=phase, name=name, durable=durable, key=key), self.assertRaises(ValueError):
                        review.review(value)
        value = fixture()
        value["second"]["recovered"]["consumers"]["market-worker"]["ack_floor"] = 0
        with self.assertRaises(ValueError):
            review.review(value)

    def test_publication_and_replay_order(self):
        for phase, key in (("first", "publishes"), ("second", "duplicates"),
                           ("second", "publishes"), ("third", "duplicates")):
            value = fixture()
            value[phase][key].reverse()
            with self.subTest(phase=phase, key=key), self.assertRaises(ValueError):
                review.review(value)
            value = fixture()
            value[phase][key][0]["duplicate"] = int(value[phase][key][0]["duplicate"])
            with self.assertRaises(ValueError):
                review.review(value)
        value = fixture()
        value["third"]["replayed"].reverse()
        with self.assertRaises(ValueError):
            review.review(value)

    def test_payload_identity_and_delivery_counts(self):
        for key, bad in (("sequence", True), ("subject", drill.AUDIT), ("message_id", "wrong"),
                         ("payload_sha256", "a"*64), ("deliveries", 0), ("deliveries", 2)):
            value = fixture()
            value["first"]["acked"][0][key] = bad
            with self.subTest(key=key, bad=bad), self.assertRaises(ValueError):
                review.review(value)
        value = fixture()
        value["second"]["acked"][1]["deliveries"] = 1
        with self.assertRaises(ValueError):
            review.review(value)
        value = fixture()
        value["second"]["capacity_refused"] = False
        with self.assertRaises(ValueError):
            review.review(value)

    def test_only_selected_crash_receipt_bytes(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            raw = encode(fixture())
            path = root/"crash.json"
            path.write_bytes(raw)
            digest = hashlib.sha256(raw).hexdigest()
            self.assertTrue(review.selected(root, digest)["selected_receipt_bytes_verified"])
            with self.assertRaises(ValueError):
                review.selected(root, "0"*64)
            for malformed in (b"{}", b'{"schema_version":1,"schema_version":1}', b"\xff", b" "*32769):
                path.write_bytes(malformed)
                with self.assertRaises(ValueError):
                    review.selected(root, hashlib.sha256(malformed).hexdigest())
            path.write_bytes(raw)
            path.rename(root/"other")
            path.symlink_to(root/"other")
            with self.assertRaises(OSError):
                review.selected(root, digest)

    def test_replacement_during_review_is_refused(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            raw = encode(fixture())
            path = root/"crash.json"
            path.write_bytes(raw)
            original = review.review
            def replace(value):
                result = original(value)
                alternative = root/"new"
                alternative.write_bytes(raw)
                alternative.replace(path)
                return result
            with patch.object(review, "review", side_effect=replace), self.assertRaises(ValueError):
                review.selected(root, hashlib.sha256(raw).hexdigest())

    def test_cli_refusal_redacted(self):
        with tempfile.TemporaryDirectory() as directory:
            with patch("sys.stdout", new_callable=io.StringIO) as output, patch("sys.stderr", new_callable=io.StringIO) as err:
                self.assertEqual(review.main(["--root", directory, "--sha256", "0"*64]), 1)
                self.assertEqual(output.getvalue(), "")
                self.assertNotIn(directory, err.getvalue())


class ProducerTests(unittest.IsolatedAsyncioTestCase):
    async def test_publish_ack_identity_and_duplicate_semantics(self):
        js = Mock()
        js.publish = AsyncMock(return_value=SimpleNamespace(stream=drill.STREAM, seq=1, duplicate=None))
        self.assertEqual(await drill.publish(js, 1), {"sequence": 1, "duplicate": False})
        subject, identity, data = drill.PAYLOADS[1]
        js.publish.assert_awaited_once_with(subject, data, headers={"Nats-Msg-Id": identity, "Nats-Expected-Stream": drill.STREAM})
        with self.assertRaises(ValueError):
            await drill.publish(js, 1, duplicate=True)
        js.publish.return_value.duplicate = True
        self.assertEqual(await drill.publish(js, 1, duplicate=True), {"sequence": 1, "duplicate": True})
        js.publish.return_value.seq = 2
        with self.assertRaises(ValueError):
            await drill.publish(js, 1, duplicate=True)

    def test_selected_message_metadata(self):
        subject, identity, data = drill.PAYLOADS[3]
        msg = SimpleNamespace(subject=subject, data=data, headers={"Nats-Msg-Id": identity,
                              "Nats-Expected-Stream": drill.STREAM},
                              metadata=SimpleNamespace(stream=drill.STREAM, num_delivered=2,
                              sequence=SimpleNamespace(stream=3, consumer=4)))
        self.assertEqual(drill.message_record(msg, 3, minimum_deliveries=2), message(3, 2))
        for attr, bad in (("subject", drill.AUDIT), ("data", b"wrong"), ("headers", None)):
            altered = deepcopy(msg)
            setattr(altered, attr, bad)
            with self.assertRaises(ValueError):
                drill.message_record(altered, 3, minimum_deliveries=2)
        msg.metadata.num_delivered = 1
        with self.assertRaises(ValueError):
            drill.message_record(msg, 3, minimum_deliveries=2)

    def test_kill_is_not_graceful_shutdown(self):
        process = Mock()
        process.poll.return_value = None
        process.wait.return_value = -signal.SIGKILL
        self.assertEqual(drill.crash(process), "SIGKILL")
        process.kill.assert_called_once_with()
        process.terminate.assert_not_called()
        process.poll.return_value = 0
        with self.assertRaises(ValueError):
            drill.crash(process)
        process.poll.return_value = None
        process.wait.return_value = -signal.SIGTERM
        with self.assertRaises(ValueError):
            drill.crash(process)

    async def test_broker_crashes_before_client_close_and_records_elapsed(self):
        calls = []
        process, nc = Mock(), Mock()
        nc.close = AsyncMock(side_effect=lambda: calls.append("close"))
        nc.jetstream.return_value = "js"
        crashes = []
        with patch.object(drill.baseline, "start_server", return_value=process), \
                patch.object(drill.baseline, "connect", new=AsyncMock(return_value=nc)), \
                patch.object(drill.baseline, "stop_server", side_effect=lambda _: calls.append("cleanup")), \
                patch.object(drill, "crash", side_effect=lambda _: calls.append("kill") or "SIGKILL"), \
                patch.object(asyncio, "sleep", new=AsyncMock()), \
                patch.object(drill.time, "monotonic_ns", side_effect=[0, 501_000_000]):
            async with drill.broker("binary", "config", "log", "url", crash_records=crashes) as js:
                self.assertEqual(js, "js")
                calls.append("exercise")
        self.assertEqual(calls, ["exercise", "kill", "close", "cleanup"])
        self.assertEqual(crashes, [{"signal": "SIGKILL", "quiescent_ns": 501_000_000}])


if __name__ == "__main__":
    unittest.main()
