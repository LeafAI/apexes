"""Deterministic checks for the bounded independent replay observer."""
import asyncio
import contextlib
import io
import time
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, call

import nats
from nats.js.errors import APIError

from qualify_jetstream_remote import fetch_replay, wait_healed, replica_diagnostics
from qualify_jetstream_replicas import current_cluster


class ReplayPullTest(unittest.IsolatedAsyncioTestCase):
    async def test_empty_pull_then_delivery(self):
        sub = AsyncMock()
        delivery = object()
        sub.fetch.side_effect = [nats.errors.TimeoutError(), [delivery]]
        self.assertIs(await fetch_replay(sub, 2), delivery)
        self.assertEqual(sub.fetch.await_args_list, [call(1, timeout=8)] * 2)

    async def test_exhausted_budget_fails(self):
        sub = AsyncMock()
        sub.fetch.side_effect = nats.errors.TimeoutError()
        with self.assertRaisesRegex(RuntimeError, "sequence 3 unavailable after four pulls"):
            await fetch_replay(sub, 3)
        self.assertEqual(sub.fetch.await_count, 4)

    async def test_other_broker_error_not_retried(self):
        sub = AsyncMock()
        sub.fetch.side_effect = APIError(code=403, description="denied")
        with self.assertRaises(APIError):
            await fetch_replay(sub, 1)
        sub.fetch.assert_awaited_once_with(1, timeout=8)

    async def test_wrong_batch_size_fails(self):
        sub = AsyncMock()
        sub.fetch.return_value = []
        with self.assertRaisesRegex(AssertionError, "exactly one delivery"):
            await fetch_replay(sub, 1)
        sub.fetch.assert_awaited_once_with(1, timeout=8)


class HealingTest(unittest.IsolatedAsyncioTestCase):
    members = {"node-0", "node-1", "node-2"}

    def info(self, current, count=3):
        return SimpleNamespace(cluster=SimpleNamespace(leader="node-0", replicas=[
            SimpleNamespace(name="node-1", current=True, offline=False),
            SimpleNamespace(name="node-2", current=current, offline=False)]),
            state=SimpleNamespace(messages=count))

    async def test_waits_for_current_replicas_and_exact_retention(self):
        ready = self.info(True)
        read = AsyncMock(side_effect=[self.info(False), self.info(True, 2), ready])
        result = await wait_healed(read, lambda v: current_cluster(v, self.members)
                                   and v.state.messages == 3, "fixture", self.members,
                                   time.monotonic() + 3)
        self.assertIs(result, ready)
        self.assertEqual(read.await_count, 3)

    async def test_timeout_keeps_replica_refusal(self):
        read = AsyncMock(return_value=self.info(False))
        with contextlib.redirect_stderr(io.StringIO()) as output:
            with self.assertRaisesRegex(RuntimeError, "timed out waiting for fixture"):
                await wait_healed(read, lambda v: current_cluster(v, self.members),
                                  "fixture", self.members, time.monotonic() + 0.05)
        self.assertIn('"current": false', output.getvalue())
        self.assertIn('node-2', output.getvalue())

    async def test_slow_read_cannot_exceed_phase_deadline(self):
        async def stalled():
            await asyncio.sleep(10)
            return self.info(True)
        start = time.monotonic()
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(RuntimeError):
            await wait_healed(stalled, lambda _: True, "fixture", self.members, start + 0.05)
        self.assertLess(time.monotonic() - start, 1)

    async def test_transient_read_error_is_retryable_but_not_a_success(self):
        ready = self.info(True)
        read = AsyncMock(side_effect=[nats.errors.TimeoutError(), ready])
        self.assertIs(await wait_healed(read, lambda v: current_cluster(v, self.members),
                                       "fixture", self.members, time.monotonic() + 3), ready)
        self.assertEqual(read.await_count, 2)

    async def test_unexpected_programming_error_propagates(self):
        read = AsyncMock(side_effect=ValueError("fixture"))
        with self.assertRaisesRegex(ValueError, "fixture"):
            await wait_healed(read, lambda _: True, "fixture", self.members,
                              time.monotonic() + 3)
        read.assert_awaited_once()

    async def test_expired_shared_deadline_does_not_start_read(self):
        read = AsyncMock(return_value=self.info(True))
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(RuntimeError):
            await wait_healed(read, lambda _: True, "fixture", self.members, time.monotonic() - 1)
        read.assert_not_awaited()

    def test_diagnostics_exclude_unknown_names(self):
        info = self.info(True)
        info.cluster.leader = "private-value"
        info.cluster.replicas[0].name = "private-value"
        result = replica_diagnostics(info, self.members)
        self.assertIsNone(result["leader"])
        self.assertEqual(result["unexpected_replica_count"], 1)
        self.assertNotIn("private-value", str(result))


if __name__ == "__main__":
    unittest.main()
