# Gap-conditioned best-level imbalance observations (#248)

The independent depth book reviewer retains the sign and fixed strength band
of the best-level quantity imbalance, (bid quantity - ask quantity) /
(bid quantity + ask quantity). Both quantities are positive normalized book
values. The seven ordered bands separate balanced, bid-side and ask-side
light, moderate and strong support. Absolute thresholds 1/4 and 1/2 belong
to the stronger band. Exact comparisons use cross multiplication, including
for directional changes within the same band. No sums of arbitrary rational
ratios are retained; this avoids a denominator-growth risk.

Each within-segment transition contributes to the existing fixed observation
gap bucket and transition kind. The bounded report preserves a 7-by-7 band
transition matrix, direction counts (including within-band directions),
the joint direction conditioned on both top-level change classes, and exact
price movement summaries conditioned on imbalance direction. Changing best
prices need not preserve the prior quantity levels; quantity direction
constraints apply only when both best prices are unchanged.

The band marginals reconcile with independent per-observation inventory,
snapshot and terminal bands. The top-class cells project to the independently
reviewed same-price quantity report; conditioned price directions and
movement moments reconcile with the independent gap-price report. Spread
and doubled-midpoint algebra holds in every conditional cohort. Segment
resets do not join observations, and each market is reviewed independently.

No unseen book levels, executed order flow, time-weighted imbalance, fill
or price predictions, continuous market coverage or deployment authorization
are implied. Receipts, collector behavior and fixed gap definitions remain
unchanged. Run the depth regression suite with ResourceWarning as error.
Issue #248 remains open pending genuine source evidence.
