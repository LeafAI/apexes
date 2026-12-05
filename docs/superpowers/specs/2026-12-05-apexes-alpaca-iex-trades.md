# 1.4.1 — Opt-in Alpaca IEX trade subscriptions

Refs #236. The unconfigured US-equity provider still refuses subscription;
the separate `AlpacaIexProvider` needs explicitly supplied market-data
credentials. No new gateway registration, environment discovery, account
signup, live trading enablement or production default is introduced.

The implementation follows Alpaca's documented JSON WebSocket protocol:
- [Streaming market data](https://docs.alpaca.markets/us/docs/streaming-market-data)
- [Real-time stock data](https://docs.alpaca.markets/us/docs/real-time-stock-pricing-data)
- [Market data plan coverage](https://docs.alpaca.markets/us/docs/about-market-data-api)

The fixed TLS endpoint is `wss://stream.data.alpaca.markets/v2/iex`; no
user-selected destination receives credentials. This is the Investors
Exchange feed, not the discontinued IEX Cloud service or consolidated
SIP data. Use an account with entitlement to this feed. Credentials
are explicit constructor inputs and are not printed or serialized by
the provider; this is not a credential custody or rotation implementation.

## Selected scope and lifecycle

A single subscription per provider (including its clones), with 1–30
distinct uppercase alphanumeric USD equity symbols, multiplier one,
and configured Nasdaq or NYSE listing venues. Other listing tapes and
punctuated symbols are outside the first increment. The server must
acknowledge exactly the selected trades and automatic correction and
cancel/error channels, and no other channels. Each handshake is bounded
to eight seconds; transient startup transport failures retry at most
twice, after 2 and 4 seconds. Authentication, entitlement, rate/connection
limits and protocol failures do not auto-retry.

A WebSocket message is limited to 256 KiB and at most 1024 records.
A complete batch is checked before emission, with no background queue.
Prices are parsed from the original JSON token without binary-float
conversion; only positive fixed decimal representations that fit the
native Decimal are admitted. A positive integer share count is required.
The source timestamp is UTC, at most nanosecond precision, not receipt
time. No inferred aggressor side. Source exchange V (IEX) and listing
tape C/A must match the selected listing identity. Core Venue represents
the configured instrument listing/routing venue, **not** execution venue;
the trade ID has a V: prefix to preserve the execution source. IDs are
not guaranteed globally unique. Conditions are validated for basic
bounded representation but not used as trading eligibility flags.

`subscribe_trades` exposes a fallible stream with a terminal failure
once, then EOF. After disconnect, timeout, corrections, cancels/errors,
or invalid/unselected data it must stop; the legacy MarketDataProvider
interface maps that termination to EOF with a redacted warning. The
caller must drop/exhaust the stream before a new subscription. Reconnect
after admission is explicit: a new epoch does not promise replay,
deduplication, gap recovery or continuous coverage. A quiet market may
hit the 180-second message wait; do not interpret it as proof of venue
outage. Do not automatically reopen after rate/entitlement failures.
No correction reconciliation, NBBO, quote/book or bar support is
introduced; do not treat the limited source as an executable consolidated
price feed.

## Verification

```sh
cargo test --locked -p apexes-market-data-usequity -- --test-threads=1
```

Deterministic tests cover exact wire values and timestamps, admission,
acknowledgement and redaction, real local WebSocket handshake and batching,
explicit reconnect, terminal correction, no retry on rate-limit or auth
refusal, and bounded startup retry. They use synthetic credentials and
local fixtures. Live Alpaca credentials, entitlement, source observations,
actual upstream throttling, reconnect and production suitability remain
unqualified. No provider-side claim of completeness or profitability.
