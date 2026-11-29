# F04.05 — Nonzero direct Spot risk progression

## Contract

Exercise the existing unified receipt-bound historical qualification
with a direct nonzero Spot execution, rather than a flat run with
preseeded risk state. Collect the opening wallet before startup; retain
actual risk opening and closing handoffs and the acknowledged coherent
checkpoint; collect closing wallet and terminal execution evidence after
closing handoff retention. Use independent expected balances, positions,
fee rows, instrument scope, observation history and pristine risk
configuration. Do not infer those inputs from the captured ledger.

The managed runner submits a direct buy and consumes a supplemental
exchange fill. Its registered and separate market monitors receive the
actual market and equity event. The retained acceptance advances the
limit counter; the applied fill triggers the configured circuit breaker;
the position monitor receives the supported empty Spot margin map.
Require complete progression qualification, persist the resulting
witness, reopen it against the selected digest and requalify it. The
original startup claim and coherent boundary remain unchanged.

## Limits

PostgreSQL, managed runner, order submission, local callbacks and
journal persistence are real; exchange transport, wallet and terminal
evidence are independently defined test fixtures. The test uses one
buy, zero fees, a pre-fill equity sample and a supplemental fill.
It does not establish upstream provenance, external fees, post-fill
market equity, leveraged margin, live state restoration or repeatable
startup authority. No production behavior or recovery gate changes.

## Verification results

Rust 1.99.0, locked dependencies: 245 OMS/EMS/live tests, 900
core/risk/research/engine tests and 27 Binance wiremock REST tests
passed (1,172 total, zero failures, four external ignored). Strict
workspace Clippy, formatting and diff checks passed; disposable
PostgreSQL stopped and removed. The initial fixture omitted an explicit
zero-valued closing fee revaluation row; corrected the fixture without
changing qualification. Full workspace build/test, independent review,
remote CI and real-service qualification remain outstanding.

## Next

Exercise multiple market observations around nonzero direct fills,
including independently supported post-fill valuation and position
state, and a completed round-trip flat boundary suitable for a
progression-bound successor. Keep the one-time claim restriction and
all unsupported-scope refusals intact.
