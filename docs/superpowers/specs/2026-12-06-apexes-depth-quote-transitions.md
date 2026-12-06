# F03.03 — Retained synchronized quote transitions (#248)

The independent normalized book reconstruction now reports exact movement
accounting over adjacent observed states within each synchronized segment.
A segment begins with its retained snapshot and must contain a linked
increment. Invalidation closes that segment. The next snapshot is not
a continuation of the previous price or quantity series. Open terminal
segments are included, but no unobserved terminal transition is added.

The existing lazy best-price heap supplies the best bid and ask after
each normalized event. From those endpoints, maintain exact rational
movement totals for bid price, ask price, spread and doubled midpoint.
Doubled midpoint is bid plus ask; divide by two to recover midpoint
movement. For each series report up/down/equal counts, positive and
negative magnitude sums, signed net, absolute sum and largest absolute
movement. A zero observed movement differs from an empty distribution.
There is no float conversion or approximation.

A joint 3-by-3 bid/ask direction table reconciles both price marginals.
For each side, distinguish price movement, same-price quantity movement
and unchanged best level. Quantity magnitudes are compared only if
the best price is unchanged; a new best price has different inventory
support even when the two quantities happen to match.

At every segment boundary the signed sum of price movements must match
its last-minus-first endpoint. Spread and doubled-midpoint changes
reconcile algebraically with bid and ask changes. The classification
also matches the separately maintained existing best-price and
best-level change counts. Aggregate only validated segment statistics;
no cross-reset price movement or cross-market net is constructed.

The accounting uses bounded counters and exact fractions. It runs in
the existing reconstruction pass with constant additional state per
active segment and per market. No individual row, new raw source,
intermediate execution path or extrapolated market movement is emitted.
The unchanged selected-byte closure and later payload/hash checks
continue to govern the paired review.

These are descriptive normalized observations, not evidence of order
flow, executions, exchange completeness, continuous liquidity or a
verified price path between recorded endpoints. Genuine collector and
independent reference coverage remain open.

Run the tests with:
```sh
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p 'test_*depth*.py'
```
