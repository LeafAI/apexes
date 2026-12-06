# Selected Alpaca source timestamp displacement (#236)

Extend the existing selected observation cadence reviewer with exact same-symbol
source timestamp displacement. The input collection format and collector are
unchanged. The diagnostic is available for each epoch and for the union of the
independently selected within-epoch observations.

For each symbol, consecutive retained rows produce a signed source timestamp
difference. The sign identifies regression, equality, or advancement. Exact
integer magnitudes retain count, sum, squared sum, extrema, and fixed inclusive
lower-bound buckets. The same magnitudes are partitioned by whether there are
intervening other-symbol rows and by the independently observed elapsed gap
bucket. The cell counts reconcile with the existing interleaving and source
direction diagnostic, and the combined signed sum telescopes to the independently
reviewed first and last source timestamps for that symbol in each epoch.

Only actual selected endpoints contribute. An equal source timestamp is a real
zero displacement; an empty cell has null extrema. The four-digit Gregorian
source timestamp range can exceed unsigned 64-bit nanoseconds, so the source
magnitude arithmetic uses bounded arbitrary-precision integers rather than the
observer clock's unsigned 64-bit range. Cross-epoch and cross-symbol pairs are
never created. Absolute source timestamps, trade IDs, and credentials are not
included in the additional diagnostic.

The differences are within-source timestamp comparisons, not observer-to-source
latency estimates. No clock alignment, representative source cadence, source
loss, delivery fault, completeness, or deployment authorization is established.
