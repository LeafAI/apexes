# Joint signed threshold timing errors (#247)

Within each fixed, fully observed landmark window, retain only observed
stage-pair cells (at most sixteen). Each cell independently accounts for
all three nested fill thresholds with matched signed timing errors,
one-sided censored lower bounds, and neither-crossed observations.

For each ordered threshold pair, including first-positive to full-order,
calculate same-sample matched lower and upper timing marginals, the
nine direction-pair counts, signed error products and signed difference
moments. A sample enters a pair only when both upper crossings are
recorded at or before the landmark; nesting then guarantees the lower
crossings. Short windows remain excluded even if they have early fills.

The difference is upper predicted-minus-observed error minus lower
predicted-minus-observed error, equal to the predicted versus observed
interval difference. Reconcile its signed sum and square sum with the
two marginal moments and the signed product; retain negative products
and exact zero differences. Opposite error directions constrain the
difference direction. Independently reconcile adjacent-pair moments with
the existing threshold progression report, and reconcile all upper
matched marginals and cell timing inventories with the landmark report.
Partition by order side with exact counts, moments and extrema.

Unlisted cells are empty. No censored error is exact, no crossing is
imputed, and no joint association proves causation or a representative
fill probability. This is bounded offline diagnostics; real empirical
maker-fill qualification remains outstanding. Issue #247 remains open.
