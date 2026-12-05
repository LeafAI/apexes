# F03.03 — Exact retained depth inventory conservation

Part of #248. The selected depth evidence reviewers already verify
normalized batch and manifest hashes, native range transitions,
reconstructed book structure, and selected instrument grids. This
additional offline reviewer independently accounts for retained
inventory changes and the quantity discarded when a segment is reset.

## Selected evidence

```sh
python3 -B scripts/review_depth_inventory.py evidence/capture \
    --sha256 "$EXPECTED_PAIR_SHA256"
```

The descriptor-pinned selected closure remains open throughout the
review of both markets. The prior journal, book, grid, recorded
availability and exact normalized payload digest checks remain
prerequisites. The new review does not rerun a collector or replay.

## Exact accounting

Maintain a separate integer tick-to-lot dictionary per side of each
active snapshot segment. Convert using only the corresponding market's
selected instrument grid, without changing decimal precision. Snapshot
rows seed an empty segment. Increment rows replace an absolute
quantity at a price, not an additive quantity. Classify each row as
seed, insert, increase, decrease, unchanged, delete, or absent delete.
Track absolute changed lots and price-ticks times changed lots,
including the previous amount for decreases and deletes. Unchanged
rows and deletes of absent prices have zero changed quantity.
Keep the sum of input row lots separate from inventory.

For every accepted observation, update the extrema of active side
inventory. Partition increments by effective changes on both sides,
only bids, only asks, or neither side; empty and unchanged increments
remain observations. At every segment close, independently recompute
the inventory and weighted inventory from the retained dictionary.
Seed plus insert plus increase minus decrease minus delete must equal
the closing quantity and weighted quantity. Seeded and inserted level
counts minus deleted levels must equal the closing level count.

An invalidation closes and discards any active inventory. A repeated
or initial invalidation with no active segment discards nothing.
An active final segment is reported as terminal retained inventory,
not as a discarded reset. Aggregate conservation reconciles all
segment endings to the discarded and terminal totals separately.
Check segment boundaries, final top of book, normalized operation
counts and input lot totals against the existing independent reviews.

## Scope and bounds

The dictionaries are bounded by the existing level, event and total
row limits. Updates use incremental integer sums; recomputation
scans active levels only at segment boundaries. No extra per-row
output or persistent level history is retained. Counts and exact lot
and tick-lot quantities remain separate for each market and side.
The weighted tick-lot value is an accounting coordinate, not
execution notional or a cross-market comparable value.

A decline in retained quantity is not evidence of a particular
trade, cancellation, or maker fill. Reset-discarded liquidity is not
an exchange removal. Observation extrema are not time-weighted
liquidity, and do not imply completeness, continuous availability,
independent source attestation or production deployment readiness.

## Verification

Sixteen regressions exercise every operation, absolute replacement,
large exact units, corrupt accounting refusal, two-market reset
reconciliation, terminal inventory, unchanged increments, selected
grid units, independent final-top checks, resource limits, exact
payload prerequisites, descriptor pinning and redacted CLI errors.
CI runs the reviewer; the optional paired capture workflow retains
inventory-review.json. No live capture or exchange qualification is
performed by the synthetic tests.
