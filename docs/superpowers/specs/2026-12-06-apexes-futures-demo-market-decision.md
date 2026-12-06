# USD-M demo market admission and flat strategy decisions (#825)

The fixed direct Binance Futures demo provider and the explicit loopback
Futures demo relay are the only constructors of the new market feed. Both
use the exact instrument from the startup-verified symbol rules of a fresh
owned flat dispatch session. A feed receives a distinct UUID and the full
owner/lease/session binding. There is no generic URL, user-supplied event
stream, Spot fallback, mainnet fallback, implicit reconnect or replay.

## Bounded observation boundary

The receiving process independently validates trade, top-of-book and mark
observations using the existing demo relay coverage rules (exact symbol and
venue, positive fields, aggregate trade IDs, per-feed order and freshness).
All three feeds must be present before decisions; earlier warmup events are
counted and not replayed to a strategy. Silence expires coverage according
to the existing per-feed deadlines.

Because separate sockets have no global ordering guarantee, the engine
retains at most 256 events in a 250 ms causal reorder window. It releases
only after the event timestamp plus that window, ordered by event time and
stable ingestion ordinal for ties. Future observations within the upstream
2-second tolerance are not exposed early. A late event behind the released
watermark, stale buffered observation, missing coverage, clock discontinuity,
EOF or queue overflow ends admission without silently skipping an event.
This window and bound are conservative initial settings, not measured demo
exchange latency or a guarantee of lossless cross-stream ordering.

Each move-only observation has an increasing sequence, source, exact
instrument, warmup count and at most two seconds of local validity (also
bounded by coverage deadline and event age). It does not certify that the
exchange or socket remains healthy after the observation was returned; the
actual execution loop must retain continuous private/public reconciliation.
The feed owns its stream; dropping it closes the source, and an invalid
observation permanently closes it rather than starting another session.

## Strategy callback seam

The existing lifecycle can invoke the retained strategy only on a fresh,
contiguous observation from the same lease and same feed UUID, with a
nonregressing local decision clock and no pending attempt. It initially
requires an exactly flat signed position. The callback sees the verified
perpetual instrument, locally reconciled USDT wallet (not free collateral),
empty position/order maps, and causal event and decision times. No fabricated
entry price, margin allocation, fee, book, capital, or health snapshot is
exposed. The synchronous SDK runs on a Tokio blocking worker; a failed,
canceled or stale result cannot return its mutated strategy to the session.

Exactly zero or one direct explicit intent is accepted. A single decision
is latched with its session-local intent ID before returning; multiple
intents, unsupported routing/terms, and nonflat or pending contexts refuse
rather than silently truncating a strategy result. No market callback
performs an order submission or calls an exchange endpoint. The operator
CLI still exposes no strategy execution command. The tests use synthetic
observations and the existing source-pinned Drift fixture offline.

Next: qualify nonflat/working context, explicit dispatch-loop orchestration,
shutdown/drain and end-to-end authenticated demo behavior. Never treat this
isolated callback seam as full live-session support.
