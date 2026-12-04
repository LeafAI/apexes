# F04.03 — Modeled one-fill Spot crossing cost

Refs #253. The existing native and Drift strategy context exposes
capacity-limited top-of-book crossing estimates and frozen simulated
fee estimates independently. The new detached modeled crossing
context combines those inputs only in a supported, explicit scenario.
No executor, order policy, live market feed or strategy defaults change.

## Eligibility

Native callers use ModeledCrossingContext::for_event(event, context).
Drift callers inspect ctx.modeled_crossing, which is null when the
same native eligibility checks fail. The context requires a unique
matching event instrument, unit multiplier, Spot asset class, valid
two-sided simulated remaining depth matching the event scope and exact
decision instant, and a matching frozen simulated cost observation
including its base and quote currencies. The existing book freshness
and integrity checks apply. Missing or one-sided depth, stale or
future quotes, unsupported instruments and missing/mismatched fee
observations are unavailable. A live top-of-book ticker is never
combined with the simulated fees.

The detached snapshot includes the instrument symbol, venue, quote
currency, book observation and decision timestamps and frozen taker
fee rate. Like other detached Drift observations, retaining it beyond
the callback does not refresh it or certify later availability.

## Calculation

For positive quantity fully covered by the selected observed best
level, choose ask for buy, bid for sell. Calculate the midpoint
crossing component with the existing checked half-spread estimator.
The hypothetical fill notional is selected level price times quantity.
Apply the frozen taker fee to that fill notional using the existing
fee estimator, not to the midpoint. The combined cost is the sum of
the midpoint crossing component and taker fee. All monetary amounts
are in quote currency under the supported instrument convention.
A zero fee rate is legitimate; an unavailable rate is not zero.
Checked arithmetic refuses overflow, zero underflow of nonzero
components and a sum that entirely loses a positive component.
Decimal arithmetic still has finite precision.

The result exposes quantity, fill_price, quote_notional,
midpoint_crossing_cost, taker_fee and combined_cost.
Drift's estimate("buy" or "sell", quantity) returns the detached
breakdown object, null for an unavailable estimate and undefined for
invalid argument shape or side. Drift numbers follow existing f64
conversion semantics, not exact Decimal serialization.

This assumes one hypothetical full fill at the observed best level.
It does not evaluate order size/tick rules, balance/reservations,
actual fill or execution latency, market impact beyond the first
level, funding, maker rebates, other charges or order admission.
No live quote, complete execution cost, profitability or guaranteed
liquidity is implied.

## Verification

```sh
cargo test --locked -p apexes-strategy --lib crossing_context
cargo test --locked -p apexes-strategy --test book_context_binding
```

Seven unit regressions and two actual interpreter regressions cover
side-specific capacity and fee notional, fractional and zero-fee
estimates, missing/live/stale/future/mismatched evidence, exact
freshness boundary, unsupported asset classes and multipliers, and
checked arithmetic. The returned synthetic probe intents are never
submitted. Issue #253 remains in progress; live fee and depth
qualification are outside this increment.
