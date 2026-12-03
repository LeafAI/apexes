#!/usr/bin/env python3
"""Explicitly authorized isolated Spot Testnet smoke; never use mainnet keys."""
import argparse
import asyncio
import hashlib
import hmac
import json
import os
from pathlib import Path
import sys
import signal
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

from production_release_gate import unique_pairs
from strategy_recovery_receipt import retain
from spot_stream_contract import (SYMBOL, TERMINAL, ack, event_matches,
                                  query_order, require, select_price)

REST = "https://testnet.binance.vision"
WS_API = "wss://ws-api.testnet.binance.vision/ws-api/v3"
RECV_WINDOW = 5000
EVENT_TIMEOUT = 20
MAX_BODY = 1024 * 1024
MAX_EVENTS = 256
MAX_LOOKUPS = 5


def sign(secret, payload):
    return hmac.new(secret.encode(), payload.encode(), hashlib.sha256).hexdigest()


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def decode(raw):
    require(0 < len(raw) <= MAX_BODY, "invalid response size")
    return json.loads(raw, object_pairs_hook=unique_pairs, parse_constant=lambda _: require(False, "invalid JSON constant"))


class Rest:
    def __init__(self, key, secret):
        self.key, self.secret = key, secret
        self.opener = urllib.request.build_opener(NoRedirect(), urllib.request.ProxyHandler({}))

    def __call__(self, method, path, params=None, *, signed=True):
        allowed = {("GET", "/api/v3/account"), ("GET", "/api/v3/openOrders"),
                   ("GET", "/api/v3/ticker/price"), ("GET", "/api/v3/order"),
                   ("POST", "/api/v3/order/test"), ("POST", "/api/v3/order"),
                   ("DELETE", "/api/v3/order")}
        require((method, path) in allowed, "unexpected Testnet request")
        require(signed == (path != "/api/v3/ticker/price"), "unexpected authentication scope")
        params = dict(params or {})
        headers = {}
        if signed:
            params.update(timestamp=int(time.time()*1000), recvWindow=RECV_WINDOW)
            headers["X-MBX-APIKEY"] = self.key
        query = urllib.parse.urlencode(params)
        if signed:
            query += "&signature=" + sign(self.secret, query)
        request = urllib.request.Request(REST + path + "?" + query, headers=headers, method=method)
        # A per-read timeout alone permits trickle responses indefinitely.
        # The POSIX CLI executes all REST calls on its main thread.
        def expired(*_):
            raise TimeoutError("REST observation deadline")
        previous = signal.signal(signal.SIGALRM, expired)
        signal.alarm(12)
        try:
            with self.opener.open(request, timeout=8) as response:
                return response.status, decode(response.read(MAX_BODY+1))
        except urllib.error.HTTPError as error:
            with error:
                return error.code, decode(error.read(MAX_BODY+1))
        finally:
            signal.alarm(0)
            signal.signal(signal.SIGALRM, previous)


def successful(rest, method, path, params=None, **kwargs):
    status, value = rest(method, path, params, **kwargs)
    require(status == 200, "Testnet request refused")
    return value


class Stream:
    def __init__(self, ws):
        self.ws = ws
        self.pending = []
        self.received = 0

    async def receive(self, deadline):
        require(self.received < MAX_EVENTS, "stream observation budget exhausted")
        remaining = deadline - time.monotonic()
        require(remaining > 0, "stream observation deadline")
        raw = await asyncio.wait_for(self.ws.recv(), remaining)
        self.received += 1
        value = decode(raw)
        require(type(value) is dict, "invalid stream envelope")
        return value

    async def call(self, method, params):
        request_id = uuid.uuid4().hex
        deadline = time.monotonic() + EVENT_TIMEOUT
        await asyncio.wait_for(self.ws.send(json.dumps(
            {"id": request_id, "method": method, "params": params})), EVENT_TIMEOUT)
        while True:
            message = await self.receive(deadline)
            if message.get("id") == request_id:
                require(type(message.get("status")) is int and message["status"] == 200
                        and "error" not in message, "stream request refused")
                return message.get("result")
            self.pending.append(message)

    async def wait_event(self, subscription, selected, order_id, status):
        deadline = time.monotonic() + EVENT_TIMEOUT
        while True:
            for index, message in enumerate(self.pending):
                if event_matches(message, subscription, selected, order_id, status):
                    self.pending.pop(index)
                    return
            self.pending.append(await self.receive(deadline))


def empty_orders(rest):
    value = successful(rest, "GET", "/api/v3/openOrders")
    require(type(value) is list and not value, "account-wide open orders not empty")


def reconcile(rest, selected, order_id, cancel_id):
    """Read the selected order only; never resubmit an ambiguous POST."""
    for attempt in range(MAX_LOOKUPS):
        params = {"symbol": SYMBOL, "orderId": order_id} if order_id is not None else selected.lookup()
        status, value = rest("GET", "/api/v3/order", params)
        # A cancel can replace the client identifier. If the submit or
        # cancel response was lost, try the preselected cancel ID, too.
        if order_id is None and status == 400 and type(value) is dict and value.get("code") == -2013:
            status, value = rest("GET", "/api/v3/order", {"symbol": SYMBOL, "origClientOrderId": cancel_id})
        if status == 200:
            order_id, state, filled = query_order(value, selected, order_id, cancel_id=cancel_id)
            if state in TERMINAL:
                empty_orders(rest)
                return order_id, state, filled
            # Cancel only the selected identity. Keep the known exchange ID
            # across retries, even when the cancel response is lost.
            try:
                rest("DELETE", "/api/v3/order", {"symbol": SYMBOL, "orderId": order_id,
                                                 "newClientOrderId": cancel_id})
            except (OSError, ValueError, TimeoutError):
                pass
        elif not (status == 400 and type(value) is dict and value.get("code") == -2013):
            raise ValueError("selected lookup refused")
        if attempt+1 < MAX_LOOKUPS:
            time.sleep(0.5)
    raise ValueError("selected order cleanup unconfirmed")


async def qualify(rest, stream, key, secret, intent_path):
    account = successful(rest, "GET", "/api/v3/account")
    require(type(account) is dict and account.get("canTrade") is True, "Testnet account not trade enabled")
    empty_orders(rest)
    await stream.call("time", {})
    ts = int(time.time()*1000)
    params = {"apiKey": key, "recvWindow": RECV_WINDOW, "timestamp": ts}
    params["signature"] = sign(secret, urllib.parse.urlencode(params))
    result = await stream.call("userDataStream.subscribe.signature", params)
    require(type(result) is dict and type(result.get("subscriptionId")) is int
            and result["subscriptionId"] >= 0, "invalid subscription identity")
    subscription = result["subscriptionId"]
    ticker = successful(rest, "GET", "/api/v3/ticker/price", {"symbol": SYMBOL}, signed=False)
    selected = select_price(ticker, "apexes-smoke-" + uuid.uuid4().hex[:23])
    cancel_id = "apexes-cancel-" + uuid.uuid4().hex[:22]
    successful(rest, "POST", "/api/v3/order/test", selected.params())
    empty_orders(rest)
    # Persist the identity BEFORE making a possibly ambiguous POST.
    intent = {"kind": "spot_testnet_smoke_intent", "network": "testnet",
              "symbol": SYMBOL, "client_order_id": selected.client_id,
              "cancel_client_order_id": cancel_id, "price": str(selected.price),
              "quantity": str(selected.quantity), "deployment_authorized": False}
    retain(intent_path, (json.dumps(intent, sort_keys=True)+"\n").encode())
    order_id = None
    passed = False
    try:
        order_id = ack(successful(rest, "POST", "/api/v3/order", selected.params()), selected)
        await stream.wait_event(subscription, selected, order_id, "NEW")
        # Reconcile checks the exact selected identity and zero fills below.
        # No assertion or stream timeout can bypass the finally cleanup.
        order_id, state, filled = reconcile(rest, selected, order_id, cancel_id)
        require(state == "CANCELED" and filled == 0, "selected order not canceled unfilled")
        await stream.wait_event(subscription, selected, order_id, "CANCELED")
        passed = True
    finally:
        try:
            order_id, state, filled = reconcile(rest, selected, order_id, cancel_id)
            require(state == "CANCELED" and filled == 0, "cleanup not zero-fill cancellation")
        except Exception:
            print("Selected order cleanup UNCONFIRMED; inspect retained intent before retrying.", file=sys.stderr)
            raise ValueError("cleanup unconfirmed") from None
    require(passed, "stream qualification incomplete")
    return {"kind": "spot_testnet_userstream_smoke", "network": "testnet",
            "new_event_verified": True, "cancel_event_verified": True,
            "terminal_zero_fill_verified": True, "account_open_orders_empty": True,
            "deployment_authorized": False}


def fixed_connect(uri):
    # The redirect hook is version-specific. Refuse an unreviewed version.
    import websockets
    require(websockets.__version__ == "15.0.1", "use reviewed websockets 15.0.1")
    from websockets.asyncio.client import connect
    # Never follow a redirect to another WebSocket host before signing.
    class FixedTestnetConnect(connect):
        def process_redirect(self, exc):
            return exc
    return FixedTestnetConnect(uri, proxy=None, open_timeout=10, close_timeout=5,
                               max_size=MAX_BODY, max_queue=16)


async def run(args):
    key = os.environ.get("APEXES_TESTNET_API_KEY", "")
    secret = os.environ.get("APEXES_TESTNET_API_SECRET", "")
    require(len(key) == len(secret) == 64 and key.isascii() and secret.isascii()
            and key.isalnum() and secret.isalnum(), "invalid Testnet credential format")
    async with fixed_connect(WS_API) as ws:
        return await qualify(Rest(key, secret), Stream(ws), key, secret, args.intent)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--intent", type=Path, required=True, help="new private retained recovery intent")
    parser.add_argument("--approve-isolated-testnet", action="store_true",
                        help="confirm isolated account, virtual funds and cleanup responsibility")
    args = parser.parse_args()
    if not args.approve_isolated_testnet:
        parser.error("explicit isolated Testnet approval required")
    try:
        require(not os.path.lexists(args.intent), "intent path already exists")
        print(json.dumps(asyncio.run(run(args)), sort_keys=True))
        return 0
    except Exception:
        print("Spot Testnet smoke refused; if intent exists, inspect selected order before retrying.", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
