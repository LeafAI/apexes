# Explicit USD-M perpetual Drift intents (#825)

The existing interpreter conversion always discarded leverage and margin
mode. The new explicit contract intent path preserves both through
OrderIntent and the existing risk and simulated execution machinery.

An example **offline test fixture**, not a live deployment strategy:

    return [{
      symbol: "BTCUSDT", venue: "binance", asset_class: "perpetual",
      side: "buy", order_type: "market", quantity: 0.001,
      leverage: 2, margin_mode: "isolated"
    }];

The explicit path requires both terms, a Binance USDT perpetual symbol,
integral leverage from 1 to 5, and exactly "isolated" or "cross".
Only positive-quantity market and limit intents are supported. Limit
price must be positive; market orders must not carry a price; no
trigger price or conditional order type is supported here. This is an
initial qualification scope, not the full exchange leverage range.

If both terms are absent, preserve legacy conversion behavior, including
older research fixtures. Never silently default one missing explicit
term. Reject explicit margin terms on Spot and other instruments.
Reject non-neutral reduce-only/close-position requests and explicit
position-side flags until the actual order lifecycle can preserve them.
A protective request must not become a plain opening order. Neutral
false/null flags are accepted for backward-compatible callers. Any
invalid item rejects its callback's entire intent batch.

Leveraged position objects returned by ctx.get_position expose signed
quantity, actual leverage, actual margin_mode (null when unknown), and
allocated_margin. The existing Spot and absent-position shapes stay
unchanged. Numeric script values retain the existing Drift numeric
representation; this is not exchange tick/lot/notional qualification.

Unit tests exercise validation and legacy compatibility. Interpreter
tests use a real opt-in fixture, and backtest integration tests drive
that fixture through the risk checker, delayed execution, margin
reservation and fill accounting for both directions and margin modes.
Unimplemented protective semantics are rejected before simulation.

This milestone does not enable the live engine or bypass its Spot-only
launch guard. The separate demo account inventory and market relay
remain independently qualified components. Product-scoped session
configuration, verified order rules, durable OMS and account/user-stream
reconciliation, reduce-only order lifecycle and actual demo launch are
still required. Do not deploy these test fixtures with real funds.
