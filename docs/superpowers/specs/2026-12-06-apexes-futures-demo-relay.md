# Isolated USD-M Futures demo market gateway (#825)

Use the already-merged isolated public demo provider in a separate
loopback-only process. No Spot PID file, market route, cache, persistence
or replay can be shared. The gateway never accepts an exchange
credential or order. The caller must select a nonzero port and one to
four unique USDT perpetual symbols.

```sh
cargo run --locked -p apexes-market-data-gateway \
  --bin apexes-futures-demo-gateway -- \
  --port 9750 --instruments BTCUSDT,ETHUSDT
```

Supply a dedicated random bearer credential (32–512 visible ASCII
characters, no comma) through APEXES_FUTURES_DEMO_RELAY_TOKEN. Never
reuse an exchange key or a production gateway token. Only local
processes are supported: the relay binds 127.0.0.1 and the consumer
connects to 127.0.0.1. No remote plaintext bearer transport.

GET /futures-demo/healthz is bearer-protected and reports 503 until
every configured symbol has a valid trade, tick and mark observation.
The /futures-demo/market WebSocket requires and returns exactly one
of each header:

- x-apexes-network: futures-demo
- x-apexes-product: binance-usdm-perpetual-v1
- x-apexes-symbol-scope: BTCUSDT,ETHUSDT (canonical sorted complete scope)

Neither missing, duplicate nor differing values admit a connection.
No legacy /market endpoint, query parameters or replay is supported.
Frames are the existing normalized MarketEvent JSON, in this explicitly
qualified product-specific connection only.

The receiving process uses BinanceFuturesDemoRelayProvider from
apexes_market_data::futures_demo_relay, with explicit port, bearer token
and the exact same perpetual instrument set. It checks both response
identity and each event, with independent symbol/feed deadlines.
A consumer is not ready to trade simply because its handshake succeeded:
it has no replay of the observations received before it connected.
The future strategy launch gate must establish its own observation and
warm-up requirements. Neither relay nor consumer reconnects across an
unmarked gap. Any upstream failure or expired component fails the relay;
lagging or disconnected clients terminate rather than silently dropping
events. Client ring and concurrent connections are bounded. No claim of
global ordering, continuous exchange trade history or live authorization.

Loopback integration tests exercise the real server/client contract,
initial coverage admission, refused Spot/product/scope/replay requests,
wrong bearer credential, foreign events, pump cancellation, and stream
termination on upstream end. Scope, per-feed freshness and event
validation also have unit tests. No exchange connection is necessary for
these deterministic tests.

This advances the actual cross-process market-data integration of #825.
Still required: operator and engine product-scoped configuration,
qualified symbol rules, account/user-stream recovery and durable order
ownership, reduce-only execution, strategy launch and authorized demo
end-to-end qualification. Existing Spot launch behavior is unchanged.

For separately pinned native staging, macOS artifacts and explicit
credential-isolated launch, see [native relay distribution](2026-12-08-apexes-futures-native-relay.md).
