# Bounded Eastmoney observation polling (1.2.1)

Opt-in single-instrument EastmoneyQuotePoller wraps the existing
observed quote retrieval. The caller supplies a venue/code, minimum
request interval (1–300 seconds), and maximum source age (1–86400
seconds). A monotonic deadline throttles success and failure; early
calls return NotDue without accessing the network. No automatic retry
or hidden task. Accepted snapshots use provider f86 timestamps and
are refused outside the source-age bound (five seconds future clock
tolerance). Identical timestamp/value repetitions return Unchanged;
conflicting same-time values or regressed timestamps fail closed.
State is in memory only and is not a durable delivery acknowledgment.
The caller owns scheduling and restart policy. A canceled request
still retains its original minimum start-to-start deadline.

Observed HTTP requests have a ten-second deadline and 64 KiB body
cap. Explicit Apexes user agent and Eastmoney quote referer match
the successful probe's request form. The legacy quote fetch and
MarketDataProvider subscription are unchanged.

On 2026-11-30 the isolated racknerd runner obtained SZSE 000001
from push2.eastmoney.com, including a second HTTP 200 using the exact
observed-quote field list. Retained JSON records source, retrieval time
and returned values (not original response bytes); f86=1796024043,
last 12.22, previous close 12.23. SSE 600000 timed out during this
round. No bid/ask values were returned. The old SSE fixture is retained.
Both fixtures are provider observations, not independent exchange
attestation. After market close their timestamps may be stale under a
short configured bound; this is deliberate, not proof of live freshness.

Four regression functions cover real SZSE values, source-age and
ordering checks, success/failure throttling and oversized response.
Formatting and diff checks pass locally; hosted Rust CI pending.
No synthetic ticks, trades, bars, continuous subscription, per-symbol
exchange freshness claim or qualified reconnect is included.
