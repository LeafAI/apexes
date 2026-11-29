# F04.05 — Registered risk successor qualification

## Contract

Retain the existing independently preserved two-fill round-trip and
no-order successor fixtures. Add a separate case with all four supported
registered slot kinds (daily limits, circuit breaker, market condition
and margin) and the corresponding shared adapter topology. Preserve
the standalone and limit-only cases unchanged in behavior.

The prior managed run closes flat with 100010 USDT, two accepted
orders, two applied fills and four causal equity observations.
Independently construct the successor's registered checker from
the test's known historical acceptance callbacks, trade prices
100 and 110, and equity observations 100000, 100010, 100010 and
100010. Do not copy any retained checkpoint into a runnable risk
checker. The matching circuit and margin slots are untripped because
the completed Spot round trip has sufficient cash and no leveraged
position.

Independently collect the successor wallet, run the no-order successor
through its own PostgreSQL store and actual opening/closing handoffs,
and requalify both transition and progression witnesses. Verify exact
shared aliases and all four pre-trade slots at the handoff. Persist
and requalify the progression-bound successor receipt.

Three negative successors preserve the same allocation, topology and
daily limit counters, but respectively omit prior market/equity
history, seed an account circuit trip with a synthetic historical
fill, or seed a margin trip with a synthetic breached margin tick.
Require the prior and next handoffs to differ in exactly the intended
slot and independently qualify each run's progression before requiring
RiskState from the successor link. Preserve one-time claims and both
durable boundaries in every completed run.

## Scope

Real PostgreSQL and managed local callbacks, independently programmed
mock exchange transport and wallet evidence. Zero fees; no leveraged
margin execution. The changed circuit and margin inputs are deliberately
synthetic negative evidence, not claims of actual historical activity.
The separate loop-local market monitor has no runnable restoration path
and is absent from the successor cases. No production code, recovery
authority, startup claims or admission policy changes.

## Verification

Rust 1.99.0 locked: all 248 OMS/EMS/live-trading tests passed against
disposable PostgreSQL, zero failures or ignored. Strict workspace
Clippy, formatting and diff checks passed. Full workspace build/test,
remote CI, independent review, authoritative external data and
real-service qualification remain outstanding.

## Next

Qualify succession between two independently preserved nonzero-execution
flat Spot boundaries, using disjoint execution identities, sufficient
configured daily limit capacity and cumulative registered risk
progression. Do not permit replayed execution identities or introduce
runnable risk restoration or new startup authority.
