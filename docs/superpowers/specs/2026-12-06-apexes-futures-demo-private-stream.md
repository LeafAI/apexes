# Authenticated USD-M demo user-stream boundary (#825)

The account observation component is separate from the existing Spot
stream. It opens an API-key-authenticated listen-key lease on the fixed
demo REST host, then connects to the demo host's private WebSocket
route. The only HTTP mutations are POST and PUT /fapi/v1/listenKey;
no trade, leverage, margin or transfer endpoint is accessible from
this component. There is no mainnet endpoint or caller override.
API keys and listen keys are not included in diagnostics.

Reference:
https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/general-info
https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/user-data-streams
https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/user-data-streams

The caller selects one USDT perpetual symbol and expected margin mode.
The scope's account-key fingerprint can be compared with the flat
startup inventory. It is not an account-ownership lease. A dedicated
demo account with no concurrent external writers is required.
The initial observation scope refuses foreign symbols, other assets,
hedged/changed margin configuration, manual/unknown client-ID format,
conditional order updates, liquidation/ADL, and unfamiliar event types
rather than ignoring potentially risk-relevant changes. A valid UUID
alone is not evidence of ownership; the next lifecycle component must
join it to the durable local order journal.

Account updates are deltas: omitted balances/positions mean no
observation, not zero or flat. Funding updates can omit positions.
Exact signed position quantities, wallet changes, margin mode, PnL,
isolated wallet and order cumulative/last quantities are retained.
Full trade updates preserve trade ID, fee, actual fill and reduce-only
identity. TRADE_LITE is a wake-up hint, not another fill. An invalid or
unsupported observation terminates the boundary and requires recovery.

Each event kind has independent event/transaction time watermarks
and bounded wall-clock freshness. No cross-kind global order or
gap-free sequence is invented. WebSocket control frames extend
transport liveness, never account observation freshness. The key lease
is renewed at 20 minutes with a 50-minute safety limit; the returned
key must match the existing one. Connections expire after 23 hours
or five minutes without transport observations. No automatic reconnect,
retry across an ambiguous lease operation, or account-wide DELETE of
a potentially shared listen key. A canceled poll invalidates the boundary.
Callers must poll continuously.

Example, with the dedicated API key in the environment:

    cargo run --locked -p apexes-gateway-binance       --example futures_demo_user_observe -- BTCUSDT isolated

This observes event kinds without printing private payloads. It does not
start a strategy, authenticate a full flat startup boundary or submit
an order. The actual demo private route still needs qualification from
an authorized environment with permitted connectivity. The tests use
typed fixtures and loopback sockets only. The next integration must
start observation before account reconciliation, establish durable
order/position ownership, handle updates across the REST seam and gate
orders on ongoing reconciled health. Existing Spot behavior is untouched.
