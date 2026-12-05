# F03.02 — Selected queue calibration source closure

Part of #247. Arithmetic validation of a calibration report cannot
establish that the input observations agree with separately retained
market data and order fill receipts. This offline reviewer requires
both selected normalized source documents and reconciles them with
the selected calibration input and report.

## Selection

Use a private trusted directory containing the existing selection.json,
input.json and report.json, plus market.json and orders.json described
below. A separate source-selection.json contains exactly:

```json
{
  "schema_version": 1,
  "kind": "queue_calibration_source_selection",
  "calibration_sha256": "<SHA-256 of selection.json>",
  "market_sha256": "<SHA-256 of market.json>",
  "orders_sha256": "<SHA-256 of orders.json>"
}
```

Select its digest through a separately trusted procedure. Run:

```sh
python3 -B scripts/review_queue_source_closure.py evidence/queue \
  --sha256 "$EXPECTED_SOURCE_SELECTION_SHA256"
```

All six leaves are descriptor-pinned and selected exact bytes are
rechecked on success. The original selection, report and independent
rational arithmetic must validate before source reconciliation.

## Normalized market receipt

The market document contains schema_version (1), kind
(queue_normalized_market_receipt), source (the calibration market_source
label), venue, symbol, start, end_inclusive, snapshots and trades.
Both time bounds are UTC-normalizable timestamps; all rows must lie
inside the inclusive window. Snapshots and trades use the calibration
input's existing normalized row shape. Only full snapshots are accepted;
no incremental reconstruction is performed. Snapshot timestamps must
be strictly increasing. Trade timestamps must be nondecreasing, with
unique trade IDs and known aggressor sides.

For each sample, verify the selected snapshot equals the latest full
snapshot at or before acceptance in this retained receipt. Equality
includes sequence, timestamp and all ordered price/quantity levels.
The complete slice of retained trades in (accepted_at, observed_until]
must equal the sample's trade list in order, including ineligible prints.
Equal-time order is preserved. Extra prints outside sample windows are
reported separately, not discarded from the selected evidence.
Exact decimals and normalized nanosecond timestamps compare by value,
not by arbitrary JSON formatting. The original input's nonoverlapping
windows, causal admission and eligibility restrictions still apply.

## Normalized order receipt

The order document contains schema_version (1), kind
(queue_normalized_order_receipt), source (the calibration
order_fill_source label), venue, symbol and orders. Each order has
order_id, accepted_at, observed_until, side, limit_price, quantity,
state_at_horizon and fills. Every fill has fill_id, timestamp, price,
quantity and liquidity. All order identities and fill identities
must be unique in the receipt.

Only maker fills at the accepted limit price are admitted in this
conservative v1 contract; price-improved or taker fills require a
different explicitly defined contract. Fills must be ordered inside
the same acceptance-exclusive, horizon-inclusive interval. Sum
positive quantities exactly without exceeding the accepted order
quantity. Horizon state must be filled for a full fill, or resting
otherwise. Cancelled, expired or otherwise terminated orders are not
within this isolated passive-order contract. The order's accepted
terms, observation horizon and sum of fills must match the selected
calibration observation; no other orders may appear in this receipt.

## Output and limitations

Report only aggregate counts of samples, selected market rows,
outside-window prints, fill rows and zero/full-fill samples, with
training and holdout partitions. No raw trade, order or fill identity
is emitted. Lookup uses timestamp indexes and disjoint sample windows,
rather than scanning the entire tape for every sample. Existing row,
arithmetic and input budgets apply, plus explicit 64-MiB market,
32-MiB order and 4-KiB selection byte ceilings.

These receipts are caller-supplied normalized documents. Matching
source labels, hashes and rows does not prove independent provenance,
upstream completeness, that the latest retained snapshot is the
latest exchange snapshot, a continuously resting order lifecycle,
absence of omitted competing orders, or actual queue position.
Synthetic receipts must never be passed off as empirical evidence.
No collection, order submission, refitting or deployment is performed.
Actual authorized independently attested market and order evidence
remains required to close #247.

Twenty-two deterministic regressions cover source identity, timestamp
boundaries, tape order, omitted prints, snapshot selection, exact
decimal equivalence, fill accounting, receipt scope, row budgets,
selected byte verification, replacement and redacted CLI refusal.
