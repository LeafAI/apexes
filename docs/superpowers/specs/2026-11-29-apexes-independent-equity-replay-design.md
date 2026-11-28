# F04.05 — Independent causal equity replay

## Contract

Require the complete existing historical offline transition qualification
before a separate, read-only equity replay inspection. Reinspect the
selected coherent database boundary and its exact journal and capture.
No previous witness or startup authorization is modified.

Replay the independently selected opening tracked allocation in an
isolated cold Spot ledger. Interleave successful journal fills in
retained application order with retained market observations, using
each sample's exact applied-fill count and observation ordinal. Derive
marks only from the retained MarkPrice events already available at the
sample, with the same base-asset mapping as the unified loop. Never
substitute the retained sample's balance or mark inputs for replayed
ones. Check the complete final ledger as before.

Require a nonempty actual equity sequence, canonical structural and
arithmetic validation, a common quote asset, exact local balance and
mark equality, and exact dispatched value. A quote balance uses unit
pricing; a nonquote balance needs a positive bounded causal mark.
Refuse missing marks, unavailable values, unsupported scope and
unrepresentable arithmetic rather than silently qualifying a fallback.

## Verification

Component coverage exercises a marked nonzero balance before and after
a fill, refuses self-consistent but premature balances and future
marks, refuses missing marks and legacy absence. The managed PostgreSQL
transition test invokes the new full independent replay inspection with
an actual captured equity sample preceding a supplemental fill.

## Limits

Retained application prefixes and market history are necessary inputs,
not proof of upstream completeness. This qualifies the supported local
Spot arithmetic, not exchange valuations, funding transfers, mark
freshness, or continuous account monitoring. No production ledger or
risk restore API, no repeatable startup permission, no changes to older
qualification semantics. Event-time coherent capture is still unsupported.

## Verification results

Rust 1.99.0, locked dependencies: 244 OMS/EMS/live tests, 896
core/risk/research/engine tests and 27 Binance wiremock REST tests
passed (1,167 total, zero failures, four external ignored). Strict
workspace Clippy, formatting and diff checks passed; disposable
PostgreSQL stopped and removed. Full workspace build/test, independent
review, remote CI and real-service qualification remain outstanding.

## Next

Replay the actual registered and separate market monitor state from
independently selected opening risk, causal market events and independently
qualified equity samples; compare the exact closing market state without
exposing runnable restored risk state.
