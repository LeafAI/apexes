# F04.03  exact read-only live depth cost arithmetic

Standalone depth slippage and the fee-inclusive live cost estimate now
use one bounded liquidity walk and one midpoint-notional crossing ratio.
The rounded VWAP is display metadata, not a separate slippage basis.
Quote amounts, midpoint, consumed quantity and the combined fee estimate
must be exactly representable as nonnegative Decimal values. The helper
uses checked integer mantissas and bounded scale alignment; intermediate
overflow, lost fractional digits, unavailable liquidity and a ratio that
rounds entirely to zero refuse the estimate. VWAP and basis-point ratios
may round to the representable Decimal precision. No floating-point
arithmetic is used for native estimates. Drift remains a numeric
projection of the same detached estimate.

The authenticated hypothetical taker fee is computed directly from the
exact quote notional and basis-point rate, cancelling powers of ten
before multiplication. An explicit zero account rate remains zero.
An unrepresentable nonzero fee or combined amount remains unavailable.
No discounted fee, fee-asset conversion, reservation, network impact,
actual fill accounting or admission authority is inferred.

Native range observations are Spot or unscoped legacy captures only;
the USD-M live source remains the Barter synchronized full-book path.
The accumulator and detached observations enforce the same product/source
contract; unscoped captures may be displayed but cannot supply scoped
fee-inclusive estimates. No market-data provider or matching behavior
changes.

Qualification covers both sides, partial and full retained liquidity,
the 1000-level bound, every source/product combination, exact scale
cancellation, precision loss, overflow, invalid clocks and malformed
books, and equality of standalone and fee-inclusive estimates.
External venue and account qualification remain outstanding.
