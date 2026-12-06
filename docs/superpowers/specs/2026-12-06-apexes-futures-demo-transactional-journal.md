# Lease-bound native Futures execution journal (#825)

This batch adds an explicit writer claim to the previously provisioned
combined product schema. It is not interchangeable with the read-only
claim or the Spot OMS runtime. The owner and database identity remain
fixed; a fresh idle claim must have empty history. Before preparation
the durable session marker must be execution_unresolved. No API clears
an armed session or automatically resubmits an ambiguous request.

Migration 6 adds nullable exact futures_realized_pnl_usdt to the existing
fills table, with a Binance/USDT scope check. Legacy and Spot rows retain
NULL, never fabricated zero. Released migrations are immutable. The
writer requires all existing Futures fills to carry actual PnL. Existing
order-evidence readers preserve the optional value; REST reconciliation
refuses changes to any committed PnL value.

Runtime privileges: retain the reader's SELECT grants and owner transition
column grants. Add only column INSERT on orders (id, symbol, venue,
asset_class, side, order_type, quantity, price, leverage, margin_mode,
filled_quantity, status, created_at, updated_at, submission_state,
reduce_only), column UPDATE on orders (exchange_order_id, status,
filled_quantity, updated_at, submission_state, terminal_delivery_seq),
column INSERT on fills (id, order_id, exchange_trade_id, symbol, venue,
side, price, quantity, fee, fee_currency, filled_at,
futures_realized_pnl_usdt), and USAGE on the two OMS sequences. No broad
table DML, prior fill mutation, immutable order identity modification,
sequence UPDATE/SELECT, auxiliary Spot/EMS state writes or DDL.

prepare_oms_order persists an exact native client UUID and Submitting
marker in a serializable transaction on the held connection. No second
working/uncertain order is allowed. Position direction is checked against
committed signed fills, including sufficient reduce-only quantity and no
implicit reversing order. Prices, quantities and fees cannot be rounded
by the existing numeric database columns. Caller must normalize prepared
timestamps to microsecond precision and separately establish fresh
settled collateral, marks, strategy/risk admission and stream continuity.
This API itself does not send a request.

commit_oms_execution compares the original exact durable prefix within
a serializable transaction, validates exchange identity, monotone
status/cumulative quantity, exact trade ordering and non-reversing
position changes. Fill rows, realized PnL, cumulative order state and
terminal delivery sequence commit atomically. Replaying the same terminal
history proposes no new fills. Stale or contradictory prefixes, duplicate
trade IDs, unknown histories, lost lease or ambiguous commit poison the
handle rather than permit a retry. The private reconciliation adapter
retains the exact pre-REST prefix and commits only the authenticated
suffix. No stream event is treated as independent fill evidence.

The settled-account adapter reads complete committed terminal histories
from the actual writer lease, checks the unchanged prefix and owner,
then publishes the projected wallet/position. It also offers lease-bound
REST comparison. The caller still needs to establish the initial
projection from owned flat startup and continuously cover the stream
seam. No claim of atomic exchange snapshot or real-order authorization.

Local PostgreSQL smoke exercises all 48 extracted DDL statements, exact
column/sequence grants, actual prepared-order insert, fill/PnL insert and
terminal update under the restricted role, and refusal of an added
immutable-column grant. All smoke changes are rolled back. Rust tests
cover writer privilege separation, partial/terminal/reducing commits,
replay, stale prefix, single-working-order admission and unowned
reduce-only refusal. The full session still needs guarded demo dispatch,
continuous reconciliation and operator integration. No real exchange
orders have been submitted.
