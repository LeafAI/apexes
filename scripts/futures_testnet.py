#!/usr/bin/env python3
"""Manual USD-M Futures demo qualification. No Apexes engine/strategy launch."""
import argparse
from contextlib import contextmanager
from decimal import Decimal, InvalidOperation, localcontext
import hashlib
import hmac
import http.client
import json
import os
from pathlib import Path
import re
import signal
import ssl
import sys
import time
from urllib.parse import urlencode

from production_release_gate import unique_pairs
from spot_testnet_preflight import credentials, evaluate_clock, require

HOST = "demo-fapi.binance.com"
MAX_BODY = 8 * 1024 * 1024
RECV_WINDOW = 5000
BUDGET = 45
PUBLIC = frozenset(("/fapi/v1/time", "/fapi/v1/exchangeInfo", "/fapi/v1/premiumIndex"))
SIGNED = frozenset((
    ("GET", "/fapi/v1/positionSide/dual"),
    ("GET", "/fapi/v1/multiAssetsMargin"),
    ("GET", "/fapi/v3/account"),
    ("GET", "/fapi/v3/positionRisk"),
    ("GET", "/fapi/v1/openOrders"),
    ("GET", "/fapi/v1/order"),
    ("POST", "/fapi/v1/order/test"),
    ("POST", "/fapi/v1/order"),
    ("DELETE", "/fapi/v1/order"),
))
ID = re.compile(r"[A-Za-z0-9_-]{1,36}")
SYMBOL = re.compile(r"[A-Z0-9]{1,14}USDT")
NUMBER = re.compile(r"-?[0-9]{1,18}(?:\.[0-9]{1,18})?")
MUTATIONS = frozenset((("POST", "/fapi/v1/order"), ("DELETE", "/fapi/v1/order")))


class DemoError(ValueError):
    """Safe, predefined diagnostic; never contains an upstream message."""


class ExchangeError(DemoError):
    def __init__(self, status, code):
        self.status = status
        self.code = code
        super().__init__(f"demo exchange refused request (HTTP {status}, code {code})")


class Uncertain(DemoError):
    pass


class Deadline(DemoError):
    pass


def decimal(raw, *, positive=False, signed=False):
    require(type(raw) is str and NUMBER.fullmatch(raw), "invalid fixed-point decimal")
    value = Decimal(raw)
    require(value > 0 if positive else signed or value >= 0, "invalid decimal sign")
    return value


def wire(value):
    return format(value, "f")


def checked_symbol(value):
    require(type(value) is str and SYMBOL.fullmatch(value), "expected an uppercase USDT symbol")
    return value


def client_id(value):
    require(type(value) is str and ID.fullmatch(value), "invalid client order ID")
    return value


def signed_query(params, secret, timestamp):
    require(type(timestamp) is int and timestamp > 0, "invalid signing time")
    require(not set(params) & {"timestamp", "recvWindow", "signature"}, "reserved signing parameter")
    query = urlencode([*params.items(), ("recvWindow", RECV_WINDOW), ("timestamp", timestamp)])
    signature = hmac.new(secret.encode("ascii"), query.encode("ascii"), hashlib.sha256).hexdigest()
    return query + "&signature=" + signature


def decode_response(raw, status):
    require(0 < len(raw) <= MAX_BODY, "invalid demo response size")
    value = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs,
                       parse_constant=lambda _: (_ for _ in ()).throw(DemoError("invalid response constant")))
    if status != 200 or (type(value) is dict and "code" in value):
        code = value.get("code") if type(value) is dict else None
        code = code if type(code) is int and -100000 <= code <= 100000 else "unknown"
        raise ExchangeError(status, code)
    return value


@contextmanager
def bounded():
    def expired(*_):
        raise Deadline("demo request budget expired")
    old = signal.signal(signal.SIGALRM, expired)
    signal.alarm(BUDGET)
    try:
        yield
    finally:
        signal.alarm(0)
        signal.signal(signal.SIGALRM, old)


class Client:
    """Fixed TLS host, no redirects, no retries, no proxy/base URL override."""
    def __init__(self, key, secret):
        self.key, self.secret = key, secret
        self.context = ssl.create_default_context()

    def raw(self, method, path, query="", *, signed=False):
        require((signed and (method, path) in SIGNED)
                or (not signed and method == "GET" and path in PUBLIC),
                "unexpected demo endpoint")
        headers = {"Accept": "application/json"}
        body = None
        if signed:
            headers["X-MBX-APIKEY"] = self.key
        if method == "POST":
            body = query.encode("ascii")
            headers["Content-Type"] = "application/x-www-form-urlencoded"
        elif query:
            path += "?" + query
        connection = http.client.HTTPSConnection(HOST, 443, timeout=5, context=self.context)
        try:
            connection.request(method, path, body=body, headers=headers)
            response = connection.getresponse()
            try:
                raw = response.read(MAX_BODY + 1)
                status = response.status
            finally:
                response.close()
        finally:
            connection.close()
        return raw, status

    def clock(self):
        wall = time.time()
        mono = time.monotonic()
        raw, status = self.raw("GET", "/fapi/v1/time")
        elapsed = time.monotonic() - mono
        return evaluate_clock(raw, status, wall, time.time(), elapsed)

    def public(self, path, **params):
        return decode_response(*self.raw("GET", path, urlencode(params)))

    def signed(self, method, path, **params):
        # Fresh bounded clock observation for each private request. No
        # compensating for a dangerously skewed local clock.
        self.clock()
        query = signed_query(params, self.secret, time.time_ns() // 1_000_000)
        try:
            result = decode_response(*self.raw(method, path, query, signed=True))
        except (OSError, ValueError, http.client.HTTPException, RecursionError) as error:
            if (method, path) in MUTATIONS:
                # Even an exchange error can represent an ambiguous execution.
                # Always reconcile by the caller's client ID; never resubmit.
                raise Uncertain("demo mutation outcome unverified; query the same client ID before any further order") from None
            raise error
        return result


def symbol_info(client, symbol):
    value = client.public("/fapi/v1/exchangeInfo")
    require(type(value) is dict and type(value.get("symbols")) is list, "invalid exchange inventory")
    rows = [v for v in value["symbols"] if type(v) is dict and v.get("symbol") == symbol]
    require(len(rows) == 1, "requested symbol not uniquely present on demo")
    row = rows[0]
    require(row.get("contractType") == "PERPETUAL" and row.get("status") == "TRADING"
            and row.get("quoteAsset") == row.get("marginAsset") == "USDT",
            "expected a trading USDT-margined perpetual")
    filters = {}
    require(type(row.get("filters")) is list, "invalid symbol filters")
    for entry in row["filters"]:
        require(type(entry) is dict and type(entry.get("filterType")) is str
                and entry["filterType"] not in filters, "invalid or duplicate symbol filter")
        filters[entry["filterType"]] = entry
    require({"PRICE_FILTER", "LOT_SIZE", "MIN_NOTIONAL"} <= set(filters),
            "missing required symbol filters")
    return filters


def enforce_grid(value, minimum, maximum, step):
    with localcontext() as ctx:
        ctx.prec = 80
        require(minimum <= value <= maximum and step > 0 and value % step == 0,
                "value outside exchange filter or grid")


def position_inventory(client, symbol):
    rows = client.signed("GET", "/fapi/v3/positionRisk", symbol=symbol)
    require(type(rows) is list and len(rows) <= 1, "unexpected one-way position inventory")
    if not rows:
        return Decimal(0)
    row = rows[0]
    require(type(row) is dict and row.get("symbol") == symbol
            and row.get("positionSide") == "BOTH", "unexpected position identity")
    return decimal(row["positionAmt"], signed=True)


def check_account(client, symbol):
    mode = client.signed("GET", "/fapi/v1/positionSide/dual")
    require(type(mode) is dict and mode.get("dualSidePosition") is False,
            "only one-way position mode is supported; change it in demo UI first")
    margin = client.signed("GET", "/fapi/v1/multiAssetsMargin")
    require(type(margin) is dict and margin.get("multiAssetsMargin") is False,
            "only single-asset margin mode is supported")
    account = client.signed("GET", "/fapi/v3/account")
    require(type(account) is dict and type(account.get("assets")) is list,
            "invalid demo account")
    assets = [r for r in account["assets"] if type(r) is dict and r.get("asset") == "USDT"]
    require(len(assets) == 1, "demo USDT collateral not present")
    available = decimal(assets[0]["availableBalance"], signed=True)
    return available, position_inventory(client, symbol)


def lookup(client, symbol, order_id):
    result = client.signed("GET", "/fapi/v1/order", symbol=symbol, origClientOrderId=order_id)
    return order_summary(result, symbol, order_id)


def order_summary(row, symbol, order_id):
    require(type(row) is dict and row.get("symbol") == symbol
            and row.get("clientOrderId") == order_id
            and type(row.get("orderId")) is int and row["orderId"] > 0
            and row.get("status") in ("NEW", "PARTIALLY_FILLED", "FILLED", "CANCELED",
                                      "EXPIRED", "EXPIRED_IN_MATCH", "REJECTED"),
            "unverified demo order response")
    result = {k: row[k] for k in ("symbol", "clientOrderId", "orderId", "status")}
    for k in ("origQty", "executedQty", "price", "avgPrice"):
        if k in row:
            result[k] = wire(decimal(row[k]))
    return result


def build_order(args, filters, position):
    qty = decimal(args.quantity, positive=True)
    price = decimal(args.price, positive=True)
    max_notional = decimal(args.max_notional, positive=True)
    require(max_notional <= 1000, "demo notional cap must be at most 1000 USDT")
    p, q = filters["PRICE_FILTER"], filters["LOT_SIZE"]
    enforce_grid(price, decimal(p["minPrice"]), decimal(p["maxPrice"]), decimal(p["tickSize"], positive=True))
    enforce_grid(qty, decimal(q["minQty"]), decimal(q["maxQty"]), decimal(q["stepSize"], positive=True))
    with localcontext() as ctx:
        ctx.prec = 80
        notional = qty * price
    require(notional <= max_notional, "requested limit notional exceeds demo cap")
    if args.reduce_only:
        require((position > 0 and args.side == "SELL" or position < 0 and args.side == "BUY")
                and qty <= position.copy_abs(), "reduce-only side/quantity does not reduce the observed position")
    else:
        require(notional >= decimal(filters["MIN_NOTIONAL"]["notional"], positive=True),
                "requested notional below exchange minimum")
        # Do not silently flip or reduce a position; the caller must use
        # reduce-only when trading against an existing position.
        require(position == 0 or (position > 0 and args.side == "BUY")
                or (position < 0 and args.side == "SELL"),
                "opposite-side order requires explicit --reduce-only")
    return {"symbol": args.symbol, "side": args.side, "type": "LIMIT",
            "positionSide": "BOTH", "timeInForce": "GTC",
            "quantity": wire(qty), "price": wire(price),
            "reduceOnly": "true" if args.reduce_only else "false",
            "newClientOrderId": args.client_id, "newOrderRespType": "ACK"}, notional


def parse(argv=None):
    p = argparse.ArgumentParser(description=__doc__, allow_abbrev=False,
        epilog="Default is --check. Only explicit --submit-demo or --cancel-demo changes virtual demo orders. "
               "No strategy or mainnet mode. Limit orders only; no automatic margin or leverage changes.")
    p.add_argument("--config", type=Path, default=Path(os.environ.get(
        "APEXES_BINANCE_FUTURES_CONFIG", str(Path.home()/".apexes/binance-futures.yaml"))))
    p.add_argument("--symbol", default="BTCUSDT")
    action = p.add_mutually_exclusive_group()
    action.add_argument("--check", action="store_true", help="read-only account and symbol preflight (default)")
    action.add_argument("--test-order", action="store_true", help="validate limit order without matching it")
    action.add_argument("--submit-demo", action="store_true", help="explicitly submit one virtual demo limit order")
    action.add_argument("--query", action="store_true", help="read existing demo order by client ID")
    action.add_argument("--cancel-demo", action="store_true", help="explicitly cancel one demo order by client ID")
    p.add_argument("--side", choices=("BUY", "SELL"))
    p.add_argument("--quantity")
    p.add_argument("--price")
    p.add_argument("--client-id")
    p.add_argument("--reduce-only", action="store_true")
    p.add_argument("--max-notional", default=None, help="per-order limit notional cap; default 100 USDT, max 1000")
    args = p.parse_args(argv)
    try:
        checked_symbol(args.symbol)
        order = args.test_order or args.submit_demo
        query = args.query or args.cancel_demo
        if order or query:
            client_id(args.client_id)
        else:
            require(args.client_id is None, "client ID only valid for order actions")
        if order:
            require(args.side is not None and args.quantity is not None and args.price is not None,
                    "order requires --side, --quantity and --price")
            decimal(args.quantity, positive=True)
            decimal(args.price, positive=True)
            args.max_notional = args.max_notional or "100"
            require(decimal(args.max_notional, positive=True) <= 1000, "demo cap exceeds 1000 USDT")
        else:
            require(all(x is None for x in (args.side, args.quantity, args.price, args.max_notional))
                    and not args.reduce_only, "order-only arguments require an order action")
    except ValueError as error:
        p.error(str(error))
    return args


def run(args, client):
    # Query and cancel must remain available even if an instrument stops
    # trading or the position mode changes. No order-entry admission needed.
    if args.query:
        return lookup(client, args.symbol, args.client_id)
    if args.cancel_demo:
        try:
            row = client.signed("DELETE", "/fapi/v1/order", symbol=args.symbol, origClientOrderId=args.client_id)
            return order_summary(row, args.symbol, args.client_id)
        except (ValueError, OSError, KeyError, TypeError, AttributeError, InvalidOperation,
                http.client.HTTPException, RecursionError, KeyboardInterrupt):
            raise Uncertain("cancel outcome unverified; query the same client ID") from None

    filters = symbol_info(client, args.symbol)
    available, position = check_account(client, args.symbol)
    if not (args.test_order or args.submit_demo):
        return {"network": "futures-demo", "symbol": args.symbol, "position_mode": "one-way",
                "margin_asset_mode": "single-asset", "available_usdt": wire(available),
                "position_quantity": wire(position), "mutations_submitted": 0,
                "strategy_launcher_supported": False}
    params, notional = build_order(args, filters, position)
    if args.submit_demo:
        # Detect reused IDs before submission. Only the documented unknown
        # order rejection admits a new ID. No automatic resubmission.
        try:
            lookup(client, args.symbol, args.client_id)
        except ExchangeError as error:
            require(error.status == 400 and error.code == -2013, "client order ID availability unverified")
        else:
            raise DemoError("client order ID already exists; query it instead")
        # Refuse other working orders for this symbol, including reductions.
        open_orders = client.signed("GET", "/fapi/v1/openOrders", symbol=args.symbol)
        require(type(open_orders) is list and not open_orders,
                "existing working orders on this symbol; reconcile first")
    result = client.signed("POST", "/fapi/v1/order/test", **params)
    require(result == {} and type(result) is dict, "unexpected demo test-order response")
    if args.test_order:
        return {"network": "futures-demo", "symbol": args.symbol,
                "clientOrderId": args.client_id, "limit_notional_usdt": wire(notional),
                "test_order_accepted": True, "matched_order_submitted": False}
    try:
        row = client.signed("POST", "/fapi/v1/order", **params)
        return order_summary(row, args.symbol, args.client_id)
    except (ValueError, OSError, KeyError, TypeError, AttributeError, InvalidOperation,
                http.client.HTTPException, RecursionError, KeyboardInterrupt):
        raise Uncertain("submit outcome unverified; query the same client ID before any further order") from None


def main(argv=None):
    args = parse(argv)
    try:
        # Separate file AND section from Spot. Secrets never leave this
        # process as environment variables, argv or stdout.
        key, secret = credentials(args.config, section_name="futures-testnet")
        with bounded():
            result = run(args, Client(key, secret))
        print(json.dumps(result, sort_keys=True, indent=2))
        return 0
    except Uncertain as error:
        print(f"ERROR: {error}. Client ID: {args.client_id}", file=sys.stderr)
        return 2
    except ExchangeError as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 1
    except (OSError, ValueError, KeyError, TypeError, AttributeError, InvalidOperation,
            http.client.HTTPException, RecursionError, ImportError):
        # Never print raw HTTP responses or credentials from parsing errors.
        print("ERROR: demo preflight/order refused; check private credentials, clock, symbol filters and account mode.", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
