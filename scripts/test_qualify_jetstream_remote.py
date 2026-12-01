"""Deterministic checks for the bounded independent replay observer."""
import unittest
from unittest.mock import AsyncMock, call

import nats
from nats.js.errors import APIError

from qualify_jetstream_remote import fetch_replay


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


if __name__ == "__main__":
    unittest.main()
