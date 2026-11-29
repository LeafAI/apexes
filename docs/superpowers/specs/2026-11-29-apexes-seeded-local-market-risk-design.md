# F04.05 — Seeded loop-local market-risk projection

## Contract

Extend the existing receipt-bound market-risk inspection to
the separately configured loop-local market condition monitor.
Independently requalify the selected seeded execution receipt,
exact transition and opening/closing risk handoffs as before.
Require that each registration kind has matching presence in
opening, closing and independently configured pristine evidence.
Reject unqualified market/margin coverage, unsupported registered
slots and absent alias topology. Require at least one actual
market event monitor (registered or loop-local).

For each configured monitor kind, privately replay the exact
retained market events with actual dispatched equity and compare
its actual closing snapshot. Independently reconstruct from
its opening snapshot and replay the same events with seeded
equity. The loop-local monitor uses its own configuration and
private reconstructed monitor; it never reuses registered
aliases, windows or handles. Reuse bounded offline arithmetic,
pristine configuration and exact opening-state checks.

Extend the read-only result with optional projected and actual
closing local snapshots. Absent local monitor evidence yields
None in both fields only when all three selections agree.
Preserve registered market slot roles, indices and aliases.
No state is applied to a running candidate. The result is
counterfactual, not a claim of causal actual valuation,
restoration authority or automatic de-risking permission.

## Evidence

Extend the existing private risk replay unit fixture: reconstruct
a local monitor with nonempty opening windows, replay independently
scripted actual and seeded inputs, verify exact closing and
counterfactual snapshots, reject non-pristine and substituted
configuration and zero equity. Original monitor stays unchanged.

Run a second independently preserved managed two-fill multi-asset
fixture from PR #191. Configure registered monitor to use trade
prices and a three-sample window; configure the separate local
monitor to use mark prices and a four-sample window. Compare exact
reference snapshots from independently scripted five observations:
seeded equity 100300, 100300, 100309.9, 100309.9, 100309.79;
actual dispatched 100001, 100001, 100010.9, 100010.9, 100010.79.
The monitor windows and configuration remain distinct, with actual
local snapshot also matching durable capture. Verify reproducible
projection, missing local configuration, non-pristine local
configuration and wrong pristine configuration refusal. The existing
registered-only fixture checks absent local result and unexpected
local configuration refusal. Preserve digest negatives, cold-risk
progression refusal, receipt reinspection and unchanged startup
claim and boundary checks.

## Verification and limits

356 risk/OMS/EMS/live-trading tests with disposable PostgreSQL,
zero failures or ignored; strict workspace Clippy, formatting
and diff checks with Rust 1.99.0 locked. Managed exchange and
market evidence mocked. Full workspace build/test, remote CI,
independent review and real-exchange qualification outstanding.
Only historical market projections are qualified; no non-market
progression or runnable restoration is provided.

## Next

Seal a bounded canonical durable seeded market-risk witness
binding selected execution and opening/closing actual risk
handoff digests, complete registered slot identity/alias and
separate local configuration, closing cursor and distinct
projected/actual snapshots. Require independent digest selection,
create-new persistence and fresh qualification before comparison.
Maintain flat-only successor admission and startup authority gates.
