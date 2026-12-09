# Tracked USD-M working-order exposure context

The native read-only `UsdmWorkingExposure::for_event(event, ctx)` and
Drift `ctx.usdm_working_exposure` describe the local tracked quantity
inventory for a unique supported linear Binance USD-M instrument.
This is a quantity envelope, not a margin requirement, exchange
position query, order-coverage certificate or admission decision.

A missing local position is explicitly distinguished from a present
flat row. Only the remaining quantities of locally tracked New and
PartiallyFilled orders contribute. The local key, product, venue,
lifecycle, remaining quantity and timestamp ordering must qualify.
Invalid selected rows refuse the entire view. Other symbols are
not aggregated into the selected instrument. An active EMS scheduling
parent makes the view unavailable because the parent-status map does
not retain the symbol or unscheduled quantity. Both order maps are
bounded to 4096 entries; there is no silent truncation.

For signed local net quantity q, total remaining buys B and sells S,
the arithmetic envelope is [q - S, q + B], including orders flagged
reduce-only. This does not establish that those orders could all
execute at once or that the tracked quantities cover the venue.
The separately labeled conditional envelope assumes exchange-enforced
reduce-only semantics, no untracked fills and the same netting
position. If ordinary buys and sells are b and s and reducing buys
and sells are rb and rs, respectively, it is:

- lower = q - s - min(rs, max(q, 0))
- upper = q + b + min(rb, max(-q, 0))

A reducing sell cannot create a short. Any ordinary buys that enable
additional reducing sells offset those extra reductions. The upper
bound is symmetric. The tests enumerate small partial-fill and
ordering scenarios. The flag itself is not proof of venue enforcement.

A separate optional mark projection values the maximum absolute
quantity in each interval at the original live-cache-admitted
indicative funding mark. Its original event/receipt times, digest
and next boundary are retained. Missing, stale, wrong-scope, directly
decoded simulated, or arithmetically unrepresentable mark evidence
leaves valuation unavailable without discarding the valid quantity
envelope. All native quantity and quote arithmetic is exact or
refuses; the existing Drift numerical projection uses floating point.

These observations exclude untracked orders, pending parent children,
unknown external positions, price movement, hedged positions,
fees, margin, risk limits and liquidation. No exchange requests,
order submission, matching, settlement or accounting are changed.
Actual service and order-coverage qualification remain external.
