# Authenticated Spot wallet observation context (#253)

The strategy callback can observe the current account wallet separately
from its strategy-owned inventory, simulated capital and ledger. This is
an informational observation, not an order-admission or reservation input.

## Scope and acquisition

The managed live Binance Spot runner starts a session-local read-only
wallet refresh task for a nonempty configuration of at most 32 exact
native Spot pairs. The OMS requires its bound inventory and matching
restored Spot scope; duplicates, unsupported pairs and mismatched base
or quote currencies refuse. The existing authenticated gateway performs
only signed GET /api/v3/account (and its existing clock synchronization).
Futures wallet balances, merged wallets, synthetic initial balances and
simulated reservation amounts are not substituted. The gateway refuses
negative or duplicate balances; the new snapshot also refuses malformed
asset identifiers, overflowing totals, empty or oversized selections
and noncausal receipt times. A missing asset is unknown, never a zero.

The task refreshes every ten seconds (skipping missed ticks). The
manager lock is held only to select and clone the gateway request,
bounded by two seconds. Network work runs outside the manager lock,
with a five-second deadline; the observed request-start/receipt
interval must also be at most five seconds. Failed or cancelled refresh
clears the cache. A single-flight ticket admits only one outstanding
account request. Equivalent reordered selections share the same scope;
a conflicting or invalid selection revokes the old ticket and clears
observations, without starting another concurrent request. A revoked
ticket cannot publish even if the old scope is selected again before it
finishes. While an unchanged scope is refreshing, previous observations
may be read only within their original freshness budget.

A new snapshot must have been requested after or at the refresh start.
Request timestamps must strictly advance and receipt timestamps must
not move backwards relative to the last accepted account snapshot.
Watermarks survive failed refreshes and scope changes for the lifetime of
the cache, but stale balances do not. Only explicitly observed selected
pairs are retained; a missing pair in the new snapshot is unavailable
rather than filled from older data. Unrelated account asset balances are
not retained in the cache. Callback reads are nonblocking and require exact configured
instrument identity, explicit base and quote balances, and no future
receipt. Age is bounded to 30 seconds from request start against both
the callback timestamp and local wall clock. No observation survives
restart, historical replay or a failed refresh.

## Context

Rust strategies use ctx.market.and_then(|m| m.spot_wallet()).
The observation carries Decimal free/locked amounts for the base and
quote and the local requested_at/received_at UTC timestamps. Its private
pair identity prevents cross-instrument attachment, including ambiguous
asset splits.

Drift strategies use ctx.spot_wallet, which is null when unavailable.
When present it contains:
- source: "authenticated_spot_wallet"
- requested_at, received_at: RFC3339 timestamps
- base.free, base.locked, quote.free, quote.locked: numeric values

Drift numeric values use the existing f64 conversion, not exact
Decimal accounting. Known zero is distinct from null. The account
wallet may contain assets owned by other allocations or strategies.
Locked funds are not spendable; free funds are not necessarily owned
or reserved for this strategy. No strategy capital, ledger, exchange
order limits, health or authorization semantics change. Actual
submission remains governed by the managed preflight and inventory
checks. No new credential handling or order requests are introduced.

## Verification

Unit tests cover causal age boundaries, pair binding, invalid balance
snapshots and Drift null/zero behavior. Pure cache regressions exercise
single-flight cancellation, scope changes and reordering, invalid scope
revocation, stale or future responses, request/receipt watermarks, exact
nanosecond boundaries, partial pair availability, bounded selection,
nonblocking reads and restart isolation. Wiremock tests verify the
authenticated GET-only Spot path and invalid/missing balance refusal.
The PostgreSQL fixture checks that requests require an exact managed
scope and own the gateway independently of the manager. Real venue
account qualification and end-to-end live timing remain outstanding.
