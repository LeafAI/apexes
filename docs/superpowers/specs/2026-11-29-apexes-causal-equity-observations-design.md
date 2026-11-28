# F04.05 — Causal account-equity observations

## Contract

The immediate-mode managed observation capture retains each actual equity
dispatch before the existing de-risking path. It records the observation
ordinal, successful applied-fill prefix, settled funding boundary, sorted
nonzero ledger balances, optional marks, valuation availability and exact
dispatched value. The sample is recorded at the actual dispatch point,
not retrospectively at completion. Supplemental fills do not create a
market sample.

Require exactly one sample per completed observation when risk dispatch
is configured, and an explicit empty sequence otherwise. Validate the
sample's fill prefix against the lower and upper bounds supplied by
the ordered applied-fill observation prefixes, nonregressing counts and
the completed observation's funding bucket. Check arithmetic using the
same sorted balance order and unit-price fallback as the existing ledger.
Bound input count, asset names and capture bytes. An unavailable valuation
has a distinct representation from genuine zero equity; it cannot pass
the independently selected local input equality check.

Extend the canonical durable capture with an optional field. Legacy
captures retain their original encoding and cannot qualify the new
evidence. No prior receipt formats or recovery authority change.

## Qualification limits

This is equality and arithmetic qualification of actual local inputs,
not independent reconstruction of the ledger. A missing mark records the
existing unit-price fallback (including the quote balance); it is not
proof of independently sourced prices. The funding bucket identifies the
settlement position, not proof of a funding transfer. Event-time capture
remains unsupported by the existing coherent checkpoint restriction.
No new production valuation rule, risk-state restore or startup authority.

## Verification

Component coverage checks exact canonical persistence, arithmetic,
ordering, fill-count bounds, funding bucket, mark mutation, legacy
absence and unavailable valuation refusal. The real PostgreSQL managed
runner test checks the actual equity sample before its supplemental
fill, with independent expected inputs and a rejected altered prefix.
Exchange I/O remains mocked.

## Verification results

Rust 1.99.0, locked dependencies: 243 OMS/EMS/live tests, 896
core/risk/research/engine tests and 27 Binance wiremock REST tests
passed (1,166 total, zero failures, four external ignored). Strict
workspace Clippy, formatting and diff checks passed; disposable
PostgreSQL stopped and removed. Full workspace build/test, independent
review, remote CI and real-service qualification remain outstanding.

## Next

Independently replay the retained equity inputs against exact opening
allocation, applied-fill prefixes and causal marks on the supported
flat Spot historical path; refuse unexplained balance or mark changes
and preserve explicit unsupported funding/valuation scope restrictions.
