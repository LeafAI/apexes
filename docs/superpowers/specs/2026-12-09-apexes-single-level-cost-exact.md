# Exact single-level crossing and standalone fee estimates

The existing admitted top-of-book observation now uses the exact shared
depth walk over precisely one retained level on each side. It never
extrapolates into missing depth. The spread itself requires exact
subtraction. Crossing quote amounts, midpoint, and notional must be
representable, with the same notional-based slippage ratio as multi-level
depth. Ratios can round for presentation; quote amounts cannot. A tiny
quantity whose quote amount or midpoint notional cannot be represented
no longer qualifies solely because its price ratio was representable.

Modeled one-fill cost uses that same walk and scaled taker fee and total
arithmetic. Source, product, freshness and frozen-fee admission are
unchanged. Live quotes cannot acquire simulated fee provenance.

Standalone fee estimates use exact positive quote notional times role
rate divided by 10000, rejecting any lost digits. This can return a
representable exact amount even when the unscaled multiplication would
overflow. Zero fees remain explicit for valid positive notional.
Authenticated live rate conversion uses exact decimal multiplication;
undiscounted role rates remain the estimate basis, not discounted rates.

No matching, actual fee settlement, execution or admission changes.
This deliberately changes hypothetical API behavior for rounded edge
cases; Drift retains its existing number conversion semantics.
Independent integer reference and parity tests cover both sides,
both fee roles, fractional and extreme amounts, source boundaries and
disabled evidence. External venue qualification is still outstanding.
