# Market dashboard live-feed qualification — 2026-12-06

## Command

```sh
RUSTFLAGS='-C debuginfo=0' CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 \
  cargo test --locked -p apexes-ui --test live_market_feed -- --ignored --nocapture
```

## Result

Passed against the unauthenticated Binance Spot mainnet public feed using
`BinanceMarketDataProvider::new().with_quiet_bars(true)`, which selects the
canonical public TLS transport and the synchronized public Spot depth path.

Observed during the bounded BTCUSDT run:

- 19 public trade events
- 91 best-bid/ask ticker events
- 1 synchronized depth snapshot
- 1 incremental depth event

The test validated positive trade/ticker values, a valid depth source range,
nonempty snapshot sides, and an advancing incremental sequence. It completed
in 0.89 seconds. No API credentials, orders, account state, or private user
streams were used.

## Scope and remaining qualification

This is a point-in-time feed-connectivity and event-shape check, not an uptime
SLA, completeness guarantee, latency benchmark, or proof of a reconstructed
trading-grade local order book. The UI intentionally labels depth deltas as
observations and does not merge them into a complete book. A manual review of
the native desktop window on a physical display remains outstanding.
