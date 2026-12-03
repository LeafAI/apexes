"""Exact selected Testnet order and stream observation contract."""
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
import re

SYMBOL = "BTCUSDT"
QUANTITY = Decimal("0.001")
MAX_NOTIONAL = Decimal("100")
CLIENT_ID = re.compile(r"apexes-smoke-[0-9a-f]{23}")
TERMINAL = {"CANCELED", "FILLED", "EXPIRED", "EXPIRED_IN_MATCH", "REJECTED"}


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def number(value):
    require(type(value) is str and len(value) <= 64
            and re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", value), "invalid decimal")
    try:
        result = Decimal(value)
    except InvalidOperation as error:
        raise ValueError("invalid decimal") from error
    require(result.is_finite() and result >= 0, "invalid decimal")
    return result


def positive_id(value):
    require(type(value) is int and 0 < value < 2**63, "invalid exchange order ID")
    return value


@dataclass(frozen=True)
class Selected:
    client_id: str
    price: Decimal
    quantity: Decimal = QUANTITY

    def __post_init__(self):
        require(type(self.client_id) is str and CLIENT_ID.fullmatch(self.client_id),
                "invalid selected client ID")
        require(type(self.price) is Decimal and self.price.is_finite()
                and self.price > 0 and self.quantity == QUANTITY
                and self.price * self.quantity <= MAX_NOTIONAL, "unsafe selected order bound")

    def params(self):
        return {"symbol": SYMBOL, "side": "BUY", "type": "LIMIT", "timeInForce": "GTC",
                "quantity": format(self.quantity, "f"), "price": format(self.price, "f"),
                "newClientOrderId": self.client_id, "newOrderRespType": "ACK"}

    def lookup(self):
        return {"symbol": SYMBOL, "origClientOrderId": self.client_id}


def select_price(ticker, client_id):
    require(type(ticker) is dict and ticker.get("symbol") == SYMBOL, "ticker scope mismatch")
    last = number(ticker.get("price"))
    # Fixed conservative candidate only; the non-matching order-test call
    # remains authoritative for current filters. No price is guaranteed not to fill.
    return Selected(client_id, (last * Decimal("0.6")).quantize(Decimal("0.01")))


def ack(value, selected):
    require(type(value) is dict and value.get("symbol") == SYMBOL
            and value.get("clientOrderId") == selected.client_id, "order acknowledgement mismatch")
    return positive_id(value.get("orderId"))


def query_order(value, selected, order_id=None, *, cancel_id=None):
    require(type(value) is dict and value.get("symbol") == SYMBOL
            and value.get("clientOrderId") in (selected.client_id, cancel_id)
            and type(value.get("clientOrderId")) is str, "order lookup identity mismatch")
    observed = positive_id(value.get("orderId"))
    require(order_id is None or observed == order_id, "exchange order ID mismatch")
    require(value.get("side") == "BUY" and value.get("type") == "LIMIT"
            and value.get("timeInForce") == "GTC"
            and number(value.get("price")) == selected.price
            and number(value.get("origQty")) == selected.quantity, "order parameters mismatch")
    executed = number(value.get("executedQty"))
    require(executed <= selected.quantity, "execution exceeds order quantity")
    status = value.get("status")
    require(type(status) is str and status in TERMINAL | {"NEW", "PARTIALLY_FILLED", "PENDING_CANCEL"},
            "unexpected order state")
    return observed, status, executed


def event_matches(message, subscription, selected, order_id, status):
    if type(message) is not dict or type(message.get("subscriptionId")) is not int or message["subscriptionId"] != subscription:
        return False
    event = message.get("event")
    if type(event) is not dict or event.get("e") != "executionReport":
        return False
    if event.get("s") != SYMBOL or type(event.get("i")) is not int or event["i"] != order_id:
        return False
    client = event.get("C") if status == "CANCELED" else event.get("c")
    if client != selected.client_id or event.get("X") != status or event.get("x") != status:
        return False
    require(event.get("S") == "BUY" and event.get("o") == "LIMIT"
            and event.get("f") == "GTC" and number(event.get("q")) == selected.quantity
            and number(event.get("p")) == selected.price and number(event.get("z")) == 0
            and number(event.get("l")) == 0, "selected event parameters or fills differ")
    return True
