# Owned USD-M wallet context (F04.03 / #253)

The USD-M wallet gateway observation introduced by #1069 is now consumed
by the managed generic live runner. This is a separate read-only callback
view, not the combined Spot/futures ledger, a reconciled demo account,
a capital allocation, or an admission or margin calculation.

The session enables the refresh only for a nonempty inventory of at most
32 unique supported Binance linear unit-multiplier perpetual instruments.
Mixed, unsupported, ambiguous and oversized configurations do not poll.
The runner fixes this inventory at executor construction. The manager
requires a running managed gate and rejects Spot inventory-bound stores.
It returns an owned future, so the two-second manager acquisition and
five-second gateway request budgets do not hold the manager lock across
network I/O. The runner uses one ten-second interval with missed ticks
skipped, using the existing tracked task lifetime.

A new request clears the prior projection; duplicate concurrent attempts
do not start more network work. Cancellation, failure, invalid scope,
stale data, or observed clock regression cannot restore old evidence.
A successful refresh retains only the selected quote observations and
does not carry forward missing assets. Both monotonic elapsed time and
wall time are bounded from the beginning of refresh to 30 seconds; the
gateway observation also enforces its own request/receipt and age limits.
Sampling happens inside the short cache lock. Callback access uses
try-lock and does not wait for refresh or acquire the OMS lock. A
blocked submission gate suppresses the view. Exact instrument identity
and causal decision time are rechecked at attachment and projection.

The additive Drift field is `ctx.usdm_wallet`, null if unavailable.
It includes source, quote_currency, requested_at, received_at, optional
updated_at, wallet, cross_wallet, cross_unrealized_pnl, available,
max_withdraw and margin_available. Negative and explicit zero values
are preserved. Rust retains Decimal; Drift numeric conversion follows
the existing context number convention. A wallet observation is not
spending authority, does not establish account mode, and does not
infer isolated collateral, risk readiness, or the availability of a
specific order. Backtest and demo executors have no such source by
default. No ledger or execution admission behavior changes.

Qualification uses controlled gateway responses and a disposable
PostgreSQL cluster. Actual authenticated venue access, account identity,
and external margin or order qualification remain outstanding.
