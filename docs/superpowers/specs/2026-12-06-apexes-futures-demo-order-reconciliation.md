# Exact private order reconciliation (#825)

A private order update or TRADE_LITE hint is not a second fill source.
The new demo account reconciler joins the private event to an existing
durable client order UUID and the selected contract, credential and
margin policy. Unknown client IDs, account deltas, stale observations
or product mismatch are refused. Account deltas require the separate
account-level reconciliation path.

The OMS reads the exact order, submission marker and bounded trade
prefix in one repeatable-read read-only transaction. It refuses
non-perpetual orders, invalid explicit terms or status, cross-order
trade ID conflicts, noncanonical IDs, incorrect fill attribution
and a durable fill sum that disagrees with the order cumulative
quantity. Persisted fill rows predate margin fields; the verified
immutable order supplies these fields during recovery.

Using the same fixed demo account REST transport and checked clock,
read the exact order by symbol/client ID, then all trades by its
exchange order ID (limit 1000), then the order again. Both order
snapshots must agree and the returned trade quantity must equal the
authoritative executed quantity. A full page is ambiguous and
refused; there is no inferred pagination. The selected contract
must use USDT fees, one-way mode and exact market or limit identity.
Validate protection, side, price, original quantity, monotonic
status, unique trade IDs, and actual trade quantities, prices and fees.
Read the local durable prefix again after REST; reject changes.

The stream event must agree with authoritative history, including
the cumulative quantity through its trade, actual fee and realized
PnL. Earlier valid events may reconcile a later authoritative state.
Only a strict suffix after the entire exact local prefix is proposed;
a duplicate observation with a fully persisted prefix returns no
new trades. A terminal order cannot gain quantity or regress.

The proposal is read-only, not submission or commit authority.
The caller still needs the dedicated ownership lease, independently
qualified durable order database, bounded account/position reconciliation,
transactional execution and delivery, private-stream continuity, and
operator/engine integration. No real order was submitted. Offline
tests and PostgreSQL evidence tests qualify the local logic; actual
authenticated demo operation remains a separate acceptance criterion.
