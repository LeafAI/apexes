# Retained depth reset endpoint support (F03.03)

Issue #248 remains in progress. This offline diagnostic compares the last
valid retained inventory before an invalidation group to the first recovered
snapshot. It uses the existing independently selected paired evidence,
journal, payload, instrument grid and inventory conservation checks.

## Invocation

```sh
python3 -B scripts/review_depth_reset_support.py "$selected_root" \
  --sha256 "$retained_selection_digest"
```

No provider connection, replay execution, or new source selection is required.

## Endpoint accounting

Each side is compared independently in the selected integer tick and lot
units. Prices are classified as removed, introduced, unchanged, increased
or decreased between endpoints. At each shared price, the smaller quantity
is the common endpoint amount; the differences are separately accumulated.
Level counts, quantity lots and price-weighted lots reconcile to both
endpoints. Aggregate comparisons preserve those conservation equations.

Leading invalidation groups have no prior endpoint. Trailing invalidation
groups have no recovered endpoint. Neither is assigned a fabricated pair.
A terminal active segment is not counted as discarded inventory. All
discarded inventory must reconcile with the earlier inventory reviewer,
including any unpaired trailing segment.

The report measures retained observation intervals from the last valid
event and the first invalidation to the recovered snapshot. Equal timestamps
are permitted. Examples are bounded to 32 pairs, with exact total counts.
Spot and perpetual inventories are never summed together.

## Interpretation

Endpoint overlap does not establish persistence of an individual order,
continuous availability, queue position or execution equivalence. Endpoint
differences are not trades, cancellations or other measured order flow.
Observation gaps are not independently measured exchange outages.
The selected grid is not historical exchange grid attestation.

Tests use synthetic retained evidence, including exact large quantities,
all five level classifications, repeated invalidations, open terminal
segments, equal timestamps, mismatched evidence, resource budgets and
selected file replacement. Genuine independently attested source evidence
remains necessary before completing the feature.
