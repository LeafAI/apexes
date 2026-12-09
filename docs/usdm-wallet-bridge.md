# Retained USD-M wallet boundary arithmetic

The offline wallet bridge recomputes the selected
[retained income review](usdm-retained-income-review.md) using original
pinned native OMS, userTrades and income capture bytes, not an editable
intermediate receipt. It compares the reported `balance` field in
two separately retained USD-M wallet responses with signed native
income amounts in the selected half-open millisecond window.

The extra independently pinned canonical JSON declaration uses
schema version 1 and kind `binance_usdm_selected_wallet_boundaries`.
It binds the same account-scope, database, journal, native selection,
report, trade-evidence, contracts and income-manifest SHA-256 values,
the trade manifest as `trade_manifest_sha256`, and the exact window.
Its `selected_assets` is a sorted unique list of up to 128 explicit
native asset codes, including all selected contract quote assets.

The named `opening` and `closing` captures specify:

- `endpoint`: "/fapi/v2/balance", matching the native gateway;
- `asset_filter`: null (declared unfiltered response);
- `boundary_time_ms`: exact window start or exclusive end;
- `requested_at_ms` and `received_at_ms`: nonnegative integer
  local timestamps bracketing that boundary within five seconds;
- `response_sha256`: independently retained exact response digest.

The opening interval must end before or at the start of the closing
interval. This selects local capture intervals; it does not prove
an atomic snapshot at either boundary. Per-row `updateTime` is
retained (zero means absent), not used as the account snapshot time.
Use files `opening.json` and `closing.json`.

```sh
python3 scripts/review_usdm_wallet_bridge.py \
  --selection selection.json --selection-sha256 "$SELECTION_PIN" \
  --report report.json --report-sha256 "$REPORT_PIN" \
  --trade-evidence trades.json --trade-evidence-sha256 "$TRADES_PIN" \
  --manifest trade-manifest.json --manifest-sha256 "$MANIFEST_PIN" \
  --contracts contracts.json --contracts-sha256 "$CONTRACTS_PIN" \
  --income-manifest income-manifest.json --income-manifest-sha256 "$INCOME_PIN" \
  --wallet-selection wallet-selection.json --wallet-selection-sha256 "$WALLET_PIN" \
  --capture-dir trade-captures --income-dir income-captures \
  --wallet-dir wallet-captures --output wallet-review.json
```

Each wallet row must contain the gateway's named selected fields and
exact decimal strings; unknown incidental fields such as account alias
are not projected. The reviewer preserves signed liabilities, cross
wallet, cross unrealized P&L, available balance, maximum withdrawal,
asset margin flag and original update time. Only `balance` enters
wallet delta arithmetic, without inferring collateral, equity or
available spend. Invalid types, duplicate asset rows, future update
times and negative maximum withdrawal refuse.

For every asset in the union of selected assets, observed wallet rows
and retained income assets, the receipt shows both boundary rows
(if present), gross credits/debits and signed income by kind, observed
wallet delta and its unexplained residual. Integer fixed-point sums
preserve exact amounts even beyond an individual wire decimal's
coefficient bound. A missing row does not become zero; its delta is
null. Out-of-scope assets remain visible and warn. No cross-asset
netting, FX or tolerance is applied. Other retained account flows
contribute to arithmetic but remain unreconciled warnings; neither
a zero residual nor matching totals override per-trade discrepancies.
Funding is retained but its accrual and settlement are unverified.

Each response is limited to 256 KiB and 128 rows. Wallet declaration
is limited to 64 KiB, receipt to 64 MiB. All previous income/trade
bounds still apply. Inputs are pinned singly linked regular files;
output is private and exclusive. Exit 0 denotes agreement of selected
native report, trade, income and wallet arithmetic with no other
unreconciled income or asset rows; 2 denotes a well-formed discrepancy
or warning; 1 refuses malformed/tampered input without a receipt.

No capture source, account identity, coverage, atomic boundary,
actual wallet balance, settled P&L, funding, regulatory compliance
or trading authorization is established. The private native PostgreSQL
fixture independently specifies synthetic opening/closing wallet
amounts and income rows, using actual restricted exporter output.
It checks arithmetic agreement, deliberate residual and capture
tampering without credentials or external services.
