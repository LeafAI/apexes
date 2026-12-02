"""Regression tests for narrow post-heal retry policy."""
import asyncio
import unittest
from unittest.mock import AsyncMock, patch

from nats.js.errors import APIError, ServiceUnavailableError

from jetstream_replay_readiness import retry_unavailable


def unavailable():
    return ServiceUnavailableError(code=503, err_code=10008,
                                   description="temporarily unavailable")


class RetryTests(unittest.IsolatedAsyncioTestCase):
    async def test_transient_explicit_rejections_then_success(self):
        op = AsyncMock(side_effect=[unavailable(), unavailable(), "exact result"])
        calls = []
        with patch("jetstream_replay_readiness.asyncio.sleep", new_callable=AsyncMock) as sleep:
            result = await retry_unavailable(op, on_retry=lambda: calls.append(1))
        self.assertEqual(result, "exact result")
        self.assertEqual(op.await_count, 3)
        self.assertEqual(len(calls), 2)
        self.assertEqual([call.args[0] for call in sleep.await_args_list], [0.25, 0.5])

    async def test_persistent_rejection_refused(self):
        op = AsyncMock(side_effect=unavailable())
        with patch("jetstream_replay_readiness.asyncio.sleep", new_callable=AsyncMock):
            with self.assertRaises(APIError):
                await retry_unavailable(op, attempts=3)
        self.assertEqual(op.await_count, 3)

    async def test_wrong_code_or_other_api_error_not_retried(self):
        for code, err_code in [(503, 10005), (400, 10008), (404, 10014)]:
            with self.subTest(code=code, err_code=err_code):
                op = AsyncMock(side_effect=APIError(code=code, err_code=err_code, description="refused"))
                with self.assertRaises(APIError):
                    await retry_unavailable(op)
                self.assertEqual(op.await_count, 1)

    async def test_pull_status_503_only_on_fetch(self):
        for pull_status in (False, True):
            op = AsyncMock(side_effect=[ServiceUnavailableError(), "message"])
            with patch("jetstream_replay_readiness.asyncio.sleep", new_callable=AsyncMock):
                if pull_status:
                    self.assertEqual(await retry_unavailable(op, pull_status=True), "message")
                    self.assertEqual(op.await_count, 2)
                else:
                    with self.assertRaises(ServiceUnavailableError):
                        await retry_unavailable(op)
                    self.assertEqual(op.await_count, 1)

    async def test_ambiguous_timeout_not_retried(self):
        op = AsyncMock(side_effect=TimeoutError("uncertain delivery"))
        with self.assertRaises(TimeoutError):
            await retry_unavailable(op)
        self.assertEqual(op.await_count, 1)

    async def test_in_flight_request_bounded_by_deadline(self):
        async def blocked():
            await asyncio.sleep(60)

        op = AsyncMock(side_effect=blocked)
        with self.assertRaises(TimeoutError):
            await retry_unavailable(op, seconds=0.02)
        self.assertEqual(op.await_count, 1)

    async def test_deadline_prevents_retry(self):
        op = AsyncMock(side_effect=unavailable())
        with self.assertRaises(APIError):
            await retry_unavailable(op, seconds=0.1)
        self.assertEqual(op.await_count, 1)


if __name__ == "__main__":
    unittest.main()
