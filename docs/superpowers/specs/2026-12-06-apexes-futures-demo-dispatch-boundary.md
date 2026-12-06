# Guarded USD-M demo dispatch session (#825)

This isolated session joins the previously qualified account observation,
private event client, ownership writer and transactional reconciliation
APIs. It never selects a Spot or mainnet endpoint. No credentials are
logged and no exchange order was sent during development.

The operator independently selects a strategy/configuration SHA-256 and
explicit risk limits. DemoDispatchLimits::configuration_digest binds the
canonical order cap, cumulative position cap and fee reserve to that
digest. Provision/claim the owner using the resulting digest; start
requires the actual matching writer lease and verifies it before network
activity. The initial scope is one Binance USDT perpetual, leverage 1–5,
one-way isolated/cross margin, maximum configured notional 1000 USDT,
and a dedicated demo account with no external writers.

The bounded private-stream pump starts before the flat startup reads and
remains active during account REST, journal and order requests. Queue
overflow, transport closure or unrecognized observations end admission.
An empty queue is only a local seam check, not proof of a gap-free
exchange snapshot or exchange account exclusivity. There is no automatic
reconnect, silent recovery or adoption of external activity.

Before dispatch the session checks a fresh settled account under the
ownership lease, no working order, a mark from the fixed demo
premiumIndex endpoint, exact symbol rules and owned signed quantity.
The lower available collateral from the two account samples is used for
admission; required estimated initial margin and fee reserve must leave
the configured minimum available USDT. Opening orders cannot implicitly
reverse the position, and reductions cannot exceed owned quantity.
Reduce-only uses the shared exact market/limit grids, conservatively
retaining minimum notional requirements. No rounding or conditional
orders; limits are preflight bounds rather than guaranteed fill prices.

The durable unresolved marker and exact client UUID are committed before
the only order POST. Clock, mark, account freshness and local stream
seam are rechecked before I/O. The transport signs the request against
the fixed demo host, includes positionSide=BOTH and explicit reduceOnly,
and never mutates leverage or margin. All nonmatching acknowledgments,
HTTP failures and uncertain requests are unresolved; no retry or
alternate endpoint. A matching ACK supplies an exchange ID, not fill
evidence or a durable execution commitment.

Order/private-trade observations use authenticated REST reconciliation
and the exact-prefix writer transaction. Partial fills are committed but
no new order is permitted until terminal history, settled wallet and
signed position agree. Account deltas at or after the authoritative
terminal update are checked against that projection; earlier partial
deltas are not presented as final evidence. A repeat of the last settled
order must reconcile without new fills. Foreign events fail closed.
Canceled mutation/reconciliation invalidates the in-memory session;
a canceled channel wait alone does not interrupt the private pump.
Working-order observation is bounded to 120 seconds, then admission
stops without guessing the order's status or canceling it automatically.

Only a never-armed observation session can finish read-only. Armed
sessions remain durably unresolved, even when flat. This batch does not
yet provide operator-controlled cancellation, an authenticated recovery
or finalization protocol, or the actual strategy engine launcher.
Tests are pure fixtures and local channel checks. Hosted Rust CI and
authorized demo connectivity remain required; the existing Spot live
guards remain unchanged.
