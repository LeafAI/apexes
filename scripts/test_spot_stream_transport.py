"""Real loopback redirect refusal with the reviewed WebSocket client."""
import asyncio
from http import HTTPStatus
import unittest

from websockets.asyncio.server import serve
from websockets.exceptions import InvalidStatus

import smoke_binance_testnet_userstream as smoke


class TransportTests(unittest.IsolatedAsyncioTestCase):
    async def test_websocket_refuses_redirect_before_second_connection(self):
        reached = []
        async def target(ws):
            reached.append(True)
        async with serve(target, "127.0.0.1", 0) as second:
            port = second.sockets[0].getsockname()[1]
            def redirect(connection, request):
                response = connection.respond(HTTPStatus.FOUND, "fixture redirect")
                response.headers["Location"] = f"ws://127.0.0.1:{port}/"
                return response
            async with serve(target, "127.0.0.1", 0, process_request=redirect) as first:
                uri = f"ws://127.0.0.1:{first.sockets[0].getsockname()[1]}/"
                with self.assertRaises(InvalidStatus):
                    async with smoke.fixed_connect(uri):
                        self.fail("redirect accepted")
                await asyncio.sleep(0)
                self.assertEqual(reached, [])
