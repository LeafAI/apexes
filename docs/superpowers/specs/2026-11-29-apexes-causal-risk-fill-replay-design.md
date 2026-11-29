# F04.05 — Causal risk fill observations and circuit replay

## Contract

Retain the actual registered in-trade fill callback's fill identity,
available market observation prefix, successful applied-fill prefix and
ordered position quantities and ledger balances. These are the exact
inputs relevant to the built-in circuit breaker, not a complete custom
monitor input. Market-loop batch callbacks use the already-applied batch
ledger; supplemental callbacks use the individual post-application ledger.
Do not infer a callback from a terminal order or synthesize one for an
automatic liquidation or de-risking execution.

Require bounded canonical projections, unique callback identity,
nonregressing observation and fill prefixes, and membership of the
callback fill in the corresponding applied prefix. Distinguish legacy
absence from a captured empty sequence. In the supported coherent direct
Spot scope require one callback per applied fill in application order.
Independently replay the opening allocation and exact applied journal,
including the causal market observations, compare each callback's
projection at its actual prefix and compare the complete closing ledger.

The read-only circuit qualification requires the full historical limit
and equity replay plus the independently selected opening risk handoff.
Reconstruct each circuit slot's tripped symbols and account flag from
the qualified fill symbol, position quantity and unpriced balance sum.
Preserve exact shared pre/in-trade alias topology, including independent
pre-trade-only slots that receive no fill callback. Compare closing
circuit state against the exact durable capture.

## Limits

The circuit breaker's account threshold currently uses the unpriced
sum of ledger balances, not independently authenticated account
equity. No change to that existing policy is made. Automatic
liquidation/de-risking gaps and unsupported EMS or event-time coherent
capture refuse complete qualification. Custom monitors, position
monitor tick progression, upstream completeness, authoritative
funding/valuation provenance and live restoration remain unqualified.
No new execution or startup authority.

## Verification

Component coverage compares actual shared circuit trips and auto-reset
with independent replay, including a distinct pre-trade-only circuit.
The PostgreSQL direct-order fixture retains the actual supplemental
fill callback and qualifies its causal ledger input and nonzero shared
account trip from the selected opening risk handoff.

## Verification results

Rust 1.99.0, locked dependencies: 244 OMS/EMS/live tests, 899
core/risk/research/engine tests and 27 Binance wiremock REST tests
passed (1,170 total, zero failures, four external ignored). Strict
workspace Clippy, formatting and diff checks passed; disposable
PostgreSQL stopped and removed. Initial legacy fixture failure corrected
by removing both missing legacy fill prefixes and dependent callback
evidence. Full workspace build/test, independent review, remote CI
and real-service qualification remain outstanding.

## Next

Retain actual registered position-monitor tick inputs and causal
observation/fill prefixes, independently reconstruct the supported
margin-status projection and qualify margin monitor progression without
granting execution or startup authority.
