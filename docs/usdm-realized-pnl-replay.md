# Selected USD-M realized P&L replay

The offline weighted-average replay extends the selected retained USD-M
trade review. It recomputes the underlying review from the exact pinned
native export and original captured trade pages, not from an editable
prior receipt. It compares modeled gross realized P&L with the retained
venue-reported amount for each exactly identity-matched trade.

Use the independently retained native selection, report, trade evidence,
capture manifest, contract declaration and capture bytes described in
[Selected retained USD-M trade evidence](usdm-retained-trade-review.md).
An additional canonical JSON opening-basis declaration has schema
version 1 and kind `binance_usdm_selected_opening_basis`. It binds the
same account-scope, database, journal, selection, report, trade-evidence
and contract SHA-256 values and exact half-open window. The declaration
must be independently pinned.

Each sorted `positions` entry contains:

- `symbol` and `quote_asset`, matching exactly one selected contract;
- `basis_at`, the exact window start string;
- `signed_quantity` and `average_entry_price` as exact decimal strings
  (flat must explicitly select both zero; nonzero requires positive entry);
- `trade_ids_in_replay_order`, every local trade ID for that symbol exactly
  once as a canonical numeric string, in nondecreasing recorded fill time.

Every selected contract needs an opening row, including a contract with
no fills. Missing opening positions, incomplete or duplicate order
membership, and reversed timestamps refuse. Same-timestamp trade order
is explicitly selected, not inferred from numeric IDs, UUIDs or export
ordering. Authenticity of that ordering and opening position is not
established by the declaration.

Example invocation:

```sh
python3 scripts/review_usdm_realized_pnl.py \
  --selection selection.json --selection-sha256 "$SELECTION_PIN" \
  --report report.json --report-sha256 "$REPORT_PIN" \
  --trade-evidence trades.json --trade-evidence-sha256 "$TRADES_PIN" \
  --manifest manifest.json --manifest-sha256 "$MANIFEST_PIN" \
  --contracts contracts.json --contracts-sha256 "$CONTRACTS_PIN" \
  --opening-basis opening-basis.json --opening-basis-sha256 "$BASIS_PIN" \
  --capture-dir captures --output pnl-review.json
```

The model maintains signed net quantity and weighted-average entry
price. Same-direction additions reweight the entry basis; opposite
fills close up to the prior absolute position, realize the price
difference times closed quantity and prior direction, retain average
entry on partial closes, reset to zero when flat, or open the flipped
remainder at fill price. All arithmetic uses bounded exact rational
numbers; the receipt records numerator/denominator and an exact
terminating decimal when representable within 56 decimal places. A
nonterminating rational is not rounded. Oversized intermediates
refuse. The selected scope is unit-multiplier linear one-way only.

The receipt includes original fill and order identity, before/after
quantity and entry basis, closed quantity, modeled gross P&L, retained
venue value and exact difference for every local fill with matching
identity. Missing or conflicting identity prevents a P&L comparison;
venue-only rows are retained separately. Gain/loss and net totals stay
in their explicit native quote asset; no cross-asset aggregation,
fee or funding netting, FX, mark-to-market, or implicit tolerance.
Equal aggregate P&L cannot hide offsetting per-fill discrepancies.

Bounds: opening declaration 4 MiB; at most 10,000 local and 10,000
venue fills for this replay; rational numerator/denominator 1024 bits;
private exclusive output at most 64 MiB. Existing underlying trade
review bounds and capture checks also apply. Exit 0 means selected
identities, quote amounts and modeled P&L values agree and the native
report has no warning; exit 2 retains disagreement or native warning;
exit 1 refuses malformed, tampered or oversized input without a receipt.

A clean receipt does not establish the actual exchange accounting
method, true opening position, complete venue history, account identity,
settled P&L, regulatory certification or trading authority. Independently
authorized external evidence remains necessary. The native private
PostgreSQL fixture exercises the original restricted exporter and
exact replay CLI with a separately specified opening short and known
close, plus altered P&L and opening-basis tamper refusal.
