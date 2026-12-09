# Selected retained USD-M trade evidence

This offline review compares an independently selected OMS window and
native trade-evidence export with explicitly selected Binance linear
USD-M `/fapi/v1/userTrades` response bytes. It does not acquire data,
contact a venue, or prove the source/account mapping.

Use a read-only native `export-execution-report` window report and its
`--trade-evidence` projection, the same independently retained
selection with expected full journal SHA-256, and independently pinned
copies of the capture manifest and linear contract declaration.

The manifest uses `binance_usdm_usertrades_selection` (schema 1 or
partitioned schema 2), the same account scope, database, journal,
report and selection digests, exact millisecond half-open window of at
most 24 hours, and complete selected per-symbol query ranges. Each
capture selects `/fapi/v1/userTrades`, the 1000-row limit, inclusive
end millisecond and exact response SHA-256. A saturated page, gap,
overlap, duplicate trade ID within a symbol or wrong product refuses.
Schema 1 uses symbol filenames; schema 2 uses
`SYMBOL.START_MS.END_MS.json`.

The canonical contract declaration has schema version 1, kind
`binance_usdm_selected_linear_contracts`, the account-scope, database
and journal digests, the identical window, and sorted `contracts`
rows. Each row contains `symbol`, `base_asset`, `quote_asset`,
`multiplier` ("1") and `position_mode` ("one_way"). The explicitly
selected quote must be USDT or USDC and the exact symbol must equal
base plus quote. Every selected symbol appears once. This is a
declared scope, not authenticated exchange metadata.

Example (replace each pin with a separately retained SHA-256):

```sh
python3 scripts/review_usdm_trade_evidence.py \
  --selection selection.json --selection-sha256 "$SELECTION_PIN" \
  --report report.json --report-sha256 "$REPORT_PIN" \
  --trade-evidence trades.json --trade-evidence-sha256 "$TRADES_PIN" \
  --manifest manifest.json --manifest-sha256 "$MANIFEST_PIN" \
  --contracts contracts.json --contracts-sha256 "$CONTRACTS_PIN" \
  --capture-dir captures --output review.json
```

The strict supported wire shape uses numeric order/trade IDs, exact
decimal strings, BUY/SELL with matching buyer flag, boolean maker
flag and positionSide BOTH. Hedge-side rows and negative commission
rebates are refused. Local evidence must contain only the selected
Binance Perpetual instrument scope and reconcile its exact identities
and amounts to the independently selected native report. Spot
reviewers retain their previous Spot-only default.

The review compares each selected trade's order identity, side, price,
quantity, native commission, commission asset and exact millisecond
timestamp. It compares modeled price-times-quantity against retained
quoteQty using exact fixed-point arithmetic, by fill, pair/side and
native quote asset/side. A venue rounding difference is explicitly
reported, not silently tolerated. Fees remain separately denominated
in their original assets.

Venue-reported signed realizedPnl and maker flags are retained per
trade, with positive, negative and zero counts, gross gain/loss and
signed net by pair and quote asset. This is not a comparison to local
realized P&L: the native fill evidence has no independently verified
opening-position basis. Neither funding nor fees are netted into P&L.
No FX or contract multiplier inference is made.

Exit 0 means selected trade identities and modeled quote amounts agree
and the native report is clean; exit 2 retains a valid discrepancy or
native warning; exit 1 refuses malformed or mismatched evidence.
Output is private, exclusive, bounded to 64 MiB and not published on
admission refusal. Existing capture bounds (64 symbols, 256 pages,
64 MiB total raw capture bytes and 50,000 trades) apply.

Even a clean review is not proof of full exchange coverage, source
authenticity, actual quote cash flows, position mode, settled P&L,
funding, compliance or trading authorization. Independently authorized
venue exports and account/source provenance remain necessary.

The private PostgreSQL native producer fixture uses a separate USD-M
window, inserts known synthetic trade/order identities, runs the
actual restricted exporter, and passes its original bytes to the
offline CLI. It verifies matching identities/turnover, discrepancy
and capture-tamper refusal without credentials or external services.
