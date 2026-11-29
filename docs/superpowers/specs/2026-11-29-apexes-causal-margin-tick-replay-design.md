# F04.05 — Causal position-monitor ticks and margin-state replay

## Contract

Retain the actual registered position-monitor tick map after funding
settlement and before liquidation, equity dispatch and strategy
evaluation. Include the completed-observation ordinal, successful
applied-fill prefix, funding bucket and ordered complete margin-status
projection (including optional ratio and liquidation price). Do not
create ticks for supplemental fills or infer them from terminal rows.
Bound canonical encoding and require one tick per completed event
when a registered checker exists. Legacy absence cannot qualify.

Independently reconstruct each tick's causal ledger prefix from the
selected opening allocation, retained market observations and exact
journal fill applications. Use the existing ledger margin-status
calculation and independently qualified tier configuration. Require
exact projection equality and the complete closing ledger. This
coherent historical path remains direct Spot only; all independently
reconstructed margin-status maps must therefore be empty, even when
Spot positions exist. Nonempty leveraged projections refuse.

Require full historical circuit, limit and equity qualification plus
the exact selected opening risk handoff. Reconstruct private registered
built-ins with their actual shared aliases. Replay position-monitor
ticks and compare exact closing margin slots. Missing ratios and empty
ticks preserve an existing trip; only an explicit healthy ratio clears
it under the existing monitor semantics. No restored checker escapes.

## Verification

Component tests compare the real shared margin monitor trip and
reset behavior against private replay, including missing ratios and
empty ticks. The isolated Spot ledger fixture refuses invented
nonempty margin status, missing ticks and legacy absence. The real
PostgreSQL direct-order fixture captures the actual empty margin tick
before the supplemental fill and qualifies the selected opening
handoff, causal prefix and closing registered margin state.

## Limits

Nonempty leveraged margin inputs are component-tested only. No
leveraged ledger, funding transfer, tier provenance, market data
completeness, authenticated exchange margin or live risk restoration
is qualified. No execution or startup authority changes.

## Verification results

Rust 1.99.0, locked dependencies: 244 OMS/EMS/live tests, 900
core/risk/research/engine tests and 27 Binance wiremock REST tests
passed (1,171 total, zero failures, four external ignored). Strict
workspace Clippy, formatting and diff checks passed; disposable
PostgreSQL stopped and removed. Full workspace build/test, independent
review, remote CI and real-service qualification remain outstanding.

## Next

Compose the independent registered market, limit, circuit and margin
progression checks into a single receipt-bound read-only qualification
using independently selected wallet and opening/closing risk handoffs.
Reject incomplete slot coverage; do not provide repeatable startup
authority or alter the existing one-time claim gate.
