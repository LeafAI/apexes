# 10.2 — Bounded gateway WebSocket session metrics

Part of #244. The existing aggregate connection and active-handler
metrics do not distinguish a replay request from an ordinary live
subscription, or report why the forwarding loop ended. The authenticated
metrics endpoint now includes a fixed-cardinality session ledger.

## Exposition

Existing unlabelled clients and client_connections_total keep their
meaning and are derived from the same copied session ledger as the
new families. The following names have the apexes_gateway_ prefix:

- sessions_started_total{mode}: completed upgrades entering the handler.
- sessions_active{mode}: handlers whose lifetime guard has not dropped.
- sessions_ended_total{mode,reason}: exactly one termination count per
  dropped handler, including unclassified drops.
- session_duration_seconds: cumulative Prometheus histogram with mode
  labels, inclusive 1, 5, 30, 60, 300 and 3600 second buckets plus
  +Inf, sum and count. Duration uses monotonic nanoseconds and includes
  the optional audit waits. It is not network or exchange latency.

Modes are live and replay_requested. The latter records the request
mode, not that replay was available, complete, or successful. The fixed
forwarding reason vocabulary is shared with the existing session audit:
peer_close, peer_eof, receive_failed, send_failed, serialization_failed,
replay_unavailable, replay_failed, lagged and source_closed. A guard
dropped before a forwarding reason was recorded counts as handler_dropped.
This extra metric reason does not change the audit schema. A known
forwarding reason is preserved even if the handler is subsequently
cancelled while awaiting its close audit. No audit success is inferred.

All series exist from process start, including zero-valued modes and
reasons. No session IDs, symbols, query values, network addresses,
credentials or arbitrary error strings appear as labels. The ledger
stores only fixed-size counters and duration sums; no per-session
history is retained. The short synchronous mutex is acquired only on
handler start, drop, or copying the scrape snapshot; it is never held
across an await or during exposition rendering.

For each mode in a single scrape, started equals active plus the sum
of ended reasons, which also equals the completed histogram count
after subtracting active from started. Histogram buckets are cumulative;
+Inf equals the count. Existing unrelated cache and forwarding metrics
remain independently sampled. Counter resets occur on process restart.
Abrupt process death cannot be counted by an in-memory guard.

## Validation

The regression suite checks fixed zero series, both request modes,
all termination reasons, inclusive histogram boundaries, cancellation
before and after an observed forwarding result, concurrent scrape
accounting, real loopback live and unavailable-replay connections,
and refusal of unauthenticated or malformed upgrades. Existing
session-audit and writer deadline tests remain unchanged in meaning.

The feature does not establish complete audit history, exchange
connectivity, upstream completeness or production alert qualification.
No alert threshold or deployment configuration is changed.
