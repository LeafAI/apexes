# Bounded recent USD-M demo recovery order history (#825)

The known-order audit and income audit match the original owned journal,
remote suffix, wallet arithmetic and bounded account-wide income. Those
observations cannot detect all unrelated regular orders, particularly
unfilled orders that were cancelled during the session. The separate
`audit-recovery-history` action adds regular-order, selected-symbol trade
and selected-symbol conditional-order history checks. It is strictly
read-only and never finalizes or releases the owner.

## Operator selection and retention

Use the same original plan, owner and runtime database confirmations,
original epoch and session UUID as the known-order and income audits.
Authorized access to the original dedicated USD-M demo account is
required. Use the dedicated runtime database and demo-only credentials;
do not include secrets in flags, logs, or retained receipts.

```sh
python3 -B /private/install/run_futures_demo_native.py \
  --binary-sha256 REVIEWED_NATIVE_SHA256 \
  audit-recovery-history /absolute/path/original-demo.json \
  --confirm-product binance-usdm-demo \
  --confirm-owner-sha256 REVIEWED_ORIGINAL_OWNER_SHA256 \
  --confirm-runtime-db-sha256 REVIEWED_ORIGINAL_RUNTIME_SHA256 \
  --confirm-plan-sha256 REVIEWED_ORIGINAL_PLAN_STDOUT_SHA256 \
  --confirm-epoch ORIGINAL_EPOCH \
  --confirm-session-id ORIGINAL_SESSION_UUID
```

The source wrapper accepts the same action and flags without the
binary digest. The original durable startup baseline must exist. The
audit refuses a window of 48 hours or longer, before venue access.
The short window conservatively accommodates the public endpoint's
three-day removal of unfilled cancelled/expired orders. It does not
guarantee demo history retention. The known-order and income-only
actions retain their existing bounds and behavior.

## Observations

After successful known-order and income reconciliation, the action
queries two independently clock-qualified end times using the original
baseline start. Each bounded observation requests:

* `GET /fapi/v1/allOrders` with no symbol filter (account-wide regular
  history), requiring every returned order to match an owned journal
  entry and every owned order to appear with the expected terminal
  state, quantity, exchange identity, creation and update times.
* `GET /fapi/v1/userTrades` with the original selected symbol and
  explicit interval, without order ID or cursor filters. Every trade
  must belong to the known order set and exactly reproduce the
  committed prefix and authenticated proposed suffix.
* `GET /fapi/v1/allAlgoOrders` with the selected symbol and explicit
  interval. Any observed conditional order is refused.
* Unfiltered income again at the same interval end, requiring exact
  agreement with the previously reconciled income rows.

The signed reads use the existing fixed demo host, clock qualification,
request time and body bounds. No mainnet or Spot fallback exists.
Each page is limited to 1000 entries. Full regular or trade pages are
refused, and a nonempty conditional page is refused. No pagination
or server-side absence guarantee is inferred. A further settled
account sample between observations must agree on wallet, position,
and isolated wallet; the durable guard must still verify its original
snapshot. Both history projections must be identical.

The public USD-M API reference makes the regular-history symbol
optional and requires it for conditional history and trade history.
It describes retention and interval bounds:
https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/All-Orders
and https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/All-Algo-Orders.
Demo support for this contract has not been established. A refusal
from the demo host is not treated as an empty history; there is no
fallback to a symbol-filtered regular page.

## Receipt and testing

The versioned output embeds the income audit and retained selected
order identity, terminal state, quantity, timestamps and trade IDs.
Its scope explicitly distinguishes an account-wide regular-history
request from selected-symbol trade and conditional-history reads.
The bounded observation agreement is not proof that the account is
exclusive, all history is complete, there are no unrelated conditional
orders on other symbols, or the exchange snapshot is atomic.
No recovery authority is granted. Do not use it to restart the session
or change the unresolved marker.

Unit tests exercise exact zero-fill cancellation, missing/foreign
orders, inconsistent fields, unknown trades and bounded page refusal.
The existing real disposable PostgreSQL and signed loopback REST
fixture now exercises the full income and history observations for
a committed partial fill and a remote terminal suffix. An unrelated
cancelled order or selected-symbol conditional order is refused without
changing the journal. Native and source launcher qualification tests
check exact marker and runtime admission. Actual authenticated demo
qualification and safe recovery finalization remain outstanding.
