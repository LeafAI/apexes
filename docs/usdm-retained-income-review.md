# Retained USD-M income review

This offline reviewer compares selected retained Binance USD-M
`/fapi/v1/income` rows with the independently pinned
[userTrades and OMS evidence](usdm-retained-trade-review.md).
It re-verifies the original bytes rather than trusting a prior review
receipt. No external service access, wallet mutation or credentials
are involved.

The additional canonical income manifest has schema version 1, kind
`binance_usdm_unfiltered_income_selection`, the same account scope,
database identity, journal, native selection, native report, trade
evidence and contracts SHA-256 values, the selected trade manifest
digest as `trade_manifest_sha256`, and the identical half-open
millisecond window.

Its ordered `captures` list partitions the entire selected window
without gaps or overlaps. Each capture specifies `endpoint`
("/fapi/v1/income"), `start_time_ms`, `end_time_ms_inclusive`,
`limit` (1000), `page` (1), `symbol_filter` and
`income_type_filter` (both null), and `response_sha256`.
Use files named `INCOME.START_MS.END_MS.json`. This declares an
unfiltered first-page query for each partition; it is not proof that
an authenticated account was queried. A saturated page refuses.

```sh
python3 scripts/review_usdm_income.py \
  --selection selection.json --selection-sha256 "$SELECTION_PIN" \
  --report report.json --report-sha256 "$REPORT_PIN" \
  --trade-evidence trades.json --trade-evidence-sha256 "$TRADES_PIN" \
  --manifest trade-manifest.json --manifest-sha256 "$MANIFEST_PIN" \
  --contracts contracts.json --contracts-sha256 "$CONTRACTS_PIN" \
  --income-manifest income-manifest.json --income-manifest-sha256 "$INCOME_PIN" \
  --capture-dir trade-captures --income-dir income-captures --output income-review.json
```

For each retained trade, expect its nonpositive commission in the
native commission asset and signed realized P&L in the declared
quote asset. Compare by exact symbol, trade ID and income kind.
A missing expected nonzero amount, unexpected row, wrong asset or
amount, or multiple rows is a discrepancy, not silently netted.
A zero expected amount may be omitted. A zero commission asset is
not established by the underlying trade evidence; an explicit zero
commission income row is retained as an unqualified warning.
Positive commission (rebate) is outside this selected contract.

Each retained income row requires the named wire fields with exact
decimal strings and integer milliseconds. Transaction identity is
unique per income kind, including across partitions. Trade-linked
rows require explicit symbol and canonical numeric string trade ID.
Funding rows require a symbol and absent trade ID. Income timestamps
are retained independently; equality with the trade execution
timestamp is not required. Cross-window settlement is not inferred.

Funding in the selected symbol and quote asset is separately retained,
not compared to estimated accrual or exposure. Other flows (including
transfers, unknown types and out-of-scope funding) remain visible and
raise a warning. Native totals preserve signed net, gross debit and
credit by income type and asset. Incidental private info strings
are not projected. No implicit FX, commission netting, settlement
or account-level balance reconstruction is performed.

Bounds: at most 256 income partitions, 2 MiB per page, 64 MiB of
income pages, 20,000 income rows and 64 MiB private exclusive
output. The underlying trade limits also apply. Exit 0 denotes a
clean native report, matching selected trade identities, gross quote
and trade income comparisons, and no other unclassified flows.
Exit 2 preserves a well-formed discrepancy or native warning.
Exit 1 refuses malformed or tampered input without a receipt.

Neither a clean receipt nor an income row establishes source
authenticity, account coverage, actual realized P&L, reconciled
funding or wallet balances, regulatory certification or authority
to trade. The native private PostgreSQL fixture uses independent
synthetic income records with the restricted exporter's actual
output and qualifies discrepancy/tamper refusal.
