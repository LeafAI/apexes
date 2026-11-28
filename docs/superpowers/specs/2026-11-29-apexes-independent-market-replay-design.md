# F04.05 — Independent market-monitor state replay

## Contract

Require exact independently selected opening and closing wallet
collections, full offline transition qualification, the actual selected
opening risk handoff receipt and independent causal equity replay.
Reinspect the exact durable capture; the opening risk snapshot must
equal the independently selected handoff. Pair each completed market
event with its independently replayed actual equity dispatch.

Privately reconstruct the supported registered built-ins with the exact
opening shared-handle topology. Deliver market and equity callbacks in
order through the existing deduplicated composite. Compare the exact
market-condition state in all pre-trade and event-monitor slots to the
closing capture, including indicator accumulators, last prices, and
reduction fractions. Qualify both opening and closing configurations
against the independent pristine candidate. Separately reconstruct and
replay the loop-local market monitor when present. No reconstructed
checker, adapter or de-risking handle escapes inspection.

The replay accepts the existing bounded snapshot formats and limits
new input values to a conservative positive numeric envelope
(1e-6 through 1e12, sensitivity at most 1e6) before invoking ordinary
indicator arithmetic. Empty event sequences and unsupported topology
refuse. Risk callback violations are observations of the private
candidate, not execution instructions.

## Verification

Component coverage replays nonpristine registered and separate monitor
windows, with shared duplicate event adapters and independent equal
configurations. Reordered inputs, reset opening, wrong closing and zero
equity refuse. The real PostgreSQL two-store qualification fixture
exercises actual registered monitor progression from selected handoffs,
rejects a cross-run handoff, and preserves both startup claims. The
separate loop-local replay is component-tested.

## Limits

Only market-monitor progression is qualified; nonmarket risk slots
are configuration-qualified, not replayed. Absent monitor roles remain
explicitly absent. Zero or negative equity and extreme numeric inputs
are not qualified by this narrow replay. The retained history does not
establish complete upstream data or exchange valuation/funding
provenance. The local monitor is not a live restored monitor.
No receipt format, live restoration or startup authority changes.

## Verification results

Rust 1.99.0, locked dependencies: 244 OMS/EMS/live tests, 897
core/risk/research/engine tests and 27 Binance wiremock REST tests
passed (1,168 total, zero failures, four external ignored). Strict
workspace Clippy, formatting and diff checks passed; disposable
PostgreSQL stopped and removed. Full workspace build/test, independent
review, remote CI and real-service qualification remain outstanding.

## Next

Retain actual registered order-acceptance callback inputs and causal
order relative to applied fills and completed market observations,
without inferring risk counter changes from terminal journal rows.
Use those inputs to qualify registered limit-counter progression on
the supported historical path, preserving existing submission gates.
