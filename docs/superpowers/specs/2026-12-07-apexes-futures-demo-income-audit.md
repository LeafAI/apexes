# Bounded authenticated USD-M demo income audit (#825)

The original known-order audit validates a durable prefix, remote terminal
order history, remote trade suffix, settled account samples and startup
wallet arithmetic. Matching arithmetic alone cannot exclude unrelated
income flows that cancel out. The new explicit `audit-recovery-income`
action adds an unfiltered signed account-wide income observation through
the same fixed demo REST client, while holding the original recovery lock.
It is not an order or ownership-transition path.

## Operator selection

Retain the original exact plan, independently reviewed owner/runtime
identities, local recovery inspection, original positive epoch and nonnil
session UUID. Only an authorized operator of the original demo account
may invoke the action. Supply the same dedicated runtime database and
demo credentials as the existing known-order audit. Do not put
credentials in CLI arguments or retained reports.

```sh
python3 -B /private/install/run_futures_demo_native.py \
  --binary-sha256 REVIEWED_NATIVE_SHA256 \
  audit-recovery-income /absolute/path/original-demo.json \
  --confirm-product binance-usdm-demo \
  --confirm-owner-sha256 REVIEWED_ORIGINAL_OWNER_SHA256 \
  --confirm-runtime-db-sha256 REVIEWED_ORIGINAL_RUNTIME_SHA256 \
  --confirm-plan-sha256 REVIEWED_ORIGINAL_PLAN_STDOUT_SHA256 \
  --confirm-epoch ORIGINAL_EPOCH \
  --confirm-session-id ORIGINAL_SESSION_UUID
```

The source wrapper accepts the same action and flags without the native
binary pin. Legacy unresolved sessions lacking the original durable
startup baseline are refused. Use a trusted build including this action.
No generic credentials, Spot, mainnet, migration role or alternative
endpoint is accepted.

## Bounded evidence and refusal

The action reuses the existing authenticated known-order audit and
requires matching startup-wallet arithmetic. It queries the signed
`GET /fapi/v1/income` route with explicit inclusive start/end times,
limit 1000, and no symbol or income-type filter. The start is the
original durable baseline observation; each end is an independently
clock-qualified exchange observation. The supported window is strictly
less than seven days. Full pages are refused rather than interpreted as
complete; no cursor or multi-page behavior is assumed on demo.

Both reads must match after canonical ordering, and a further account
sample must match the previously audited wallet, isolated wallet and
position. Only USDT commission and realized-PnL rows for the selected
symbol and known exchange trade IDs are admitted. Match every nonzero
commission and realized PnL exactly against all committed fills and
the remote suffix, refuse duplicate trade/kind or transaction/kind
pairs, reject foreign flows (including zero-value transfers or funding),
and refuse changed history. Known zero-valued income rows may be
omitted; unknown zero rows still refuse. Totals must reconcile exactly
to the prior trade projection. The original durable history is checked
again under the advisory lock before success.

The public USD-M endpoint contract documents the inclusive bounds,
unfiltered income types, maximum limit and transaction ID uniqueness
within income type: https://developers.binance.com/docs/derivatives/usds-margined-futures/account/rest-api/Get-Income-History.
That contract is not evidence that a demo account actually returns a
complete history; demo support still needs authorized qualification.

## Output and qualification

The separate versioned receipt embeds the unchanged known-order audit
and the selected interval bounds, observed income rows and exact totals.
Protect it as private account evidence. The bounded agreement flag
reports local reconciliation of observations, not an atomic exchange
snapshot, full exchange history, absence of external actions or a
release/resume permission. No fill suffix is committed, no owner marker
is advanced, no order or listen-key mutation occurs, and no automatic
retry or recovery is added. Funding and transfers are explicitly outside
the currently supported recovery contract. An operator must retain
the unresolved marker on failure.

Unit regressions exercise the exact signed query scope, window, row and
trade identities, commission/PnL arithmetic, duplicates, missing
records, unknown flows and versioned receipt authority flags. A
test-only loopback venue with actual disposable PostgreSQL exercises a
partially committed order and remote terminal suffix, then changed and
foreign income history, without mutating the durable journal. Source
wrapper, staged native and both macOS qualification paths check the
new action's original-marker and runtime admission. No real exchange
requests are made by these tests. Authenticated end-to-end qualification
and separately qualified safe finalization remain outstanding.
