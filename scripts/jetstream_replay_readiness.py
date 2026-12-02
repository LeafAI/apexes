"""Bounded recovery from explicit JetStream service-unavailable replies."""
import asyncio
import time

from nats.js.errors import APIError, ServiceUnavailableError

REPLAY_DURABLE = "partition-replay"


async def retry_unavailable(operation, *, seconds=15, attempts=8, on_retry=None, pull_status=False):
    """Retry explicit 503/10008 or, for pull only, the explicit 503 status.

    Each caller retains its own API request timeout. The shared deadline
    also bounds in-flight requests. No retry of publish or ack operations.
    """
    deadline = time.monotonic() + seconds
    for index in range(attempts):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("post-heal replay readiness deadline")
        try:
            return await asyncio.wait_for(operation(), timeout=remaining)
        except APIError as error:
            rejected = error.code == 503 and error.err_code == 10008
            # nats-py 2.17.0 converts a pull status 503 into this typed
            # exception without copying code/description from the header.
            pull_rejected = (pull_status and type(error) is ServiceUnavailableError
                             and error.code is None and error.err_code is None)
            if not (rejected or pull_rejected) or index + 1 == attempts:
                raise
            delay = min(0.25 * (2 ** index), 2)
            if time.monotonic() + delay >= deadline:
                raise
            if on_retry is not None:
                on_retry()
            await asyncio.sleep(delay)
    raise RuntimeError("post-heal replay retry budget exhausted")
