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

## Bounded explicit observation command

For an operator with authorized Alpaca data access, the standalone
`alpaca-observe` binary records one bounded subscription attempt. Inject
`APEXES_ALPACA_KEY_ID` and `APEXES_ALPACA_SECRET_KEY` through the
operator's existing secret environment, not command-line arguments.
Do not paste credentials into issue comments, shell history or evidence.

```sh
cargo build --locked -p apexes-market-data-usequity --bin alpaca-observe
umask 077
target/debug/alpaca-observe 60 1000 NASDAQ:AAPL,NYSE:IBM > observation.json
status=$?
sha256sum observation.json
```

The three positional arguments select observation duration (1–600
seconds after admission), count (1–10,000 trades) and an explicit comma
separated listing-venue/symbol scope (1–30 distinct symbols). The
existing bounded startup retries precede that observation window.
Select the limits before connecting. The adapter's idle timeout may end
a quiet window earlier. No order placement, automatic subscription after
termination, gateway modification or deployment configuration occurs.

The command emits one bounded JSON report (at most 8 MiB) including a
redacted admission failure or the actual selected normalized trades,
in receipt order. Per-symbol counts, first/last and min/max source
timestamps, and counts of strictly regressing source timestamps are
computed without sorting or dropping duplicate trades. Each trade
retains a local ordinal and monotonic elapsed nanoseconds since admission.
The elapsed value describes when the observation loop received the
normalized event, not wire-arrival time or network latency. Wall times
and monotonic intervals remain separate. Raw exchange frames, trade
conditions and a proof of complete exchange coverage are not retained.

The first duration limit, count limit, terminal stream failure or
unexpected EOF stops the selected observation. The command releases the
stream rather than silently reconnecting. An exit status of zero means
a normal limit was reached and every selected symbol appeared at least
once. Nonzero status with a complete JSON report is valid negative or
partial evidence (including no observations, missing selected symbol,
admission or stream failure); invalid configuration, missing/malformed
credentials or I/O failure may produce no complete report. Always retain
exit status along with the exact bytes and verify that output is complete.
Do not treat a report as evidence that the credential or listing identity
is independently attested. The command's positive status is not a
qualification or trading-authorization gate.

Synthetic stream tests cover timing, order and precision, per-symbol
summaries, partial results, failures and output bounds, plus a real
loopback subscription with correction termination. CLI refusal tests
never use live credentials. Real upstream access, throttling behavior,
source identity and independent provenance still require operator
qualification. This increment leaves issue #236 in progress.
