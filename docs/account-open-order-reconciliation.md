# Account-wide Spot open-order reconciliation

`apexes_live_trading::inspect_account_open_orders` produces a read-only,
point-in-time comparison between the complete account-wide Spot open-order
inventory returned by the authenticated venue adapter and the open orders in
an independently selected coherent OMS/EMS journal.

The adapter contract is deliberately strict. `SpotEvidenceSource::account_open_orders`
must return every account order, including manual orders and client IDs that
are not Apexes UUIDs. Missing fields, unsupported order types/statuses,
duplicate client/exchange IDs within the same symbol, or inventories above
the bounded evidence capacity fail closed. Binance order identities are
symbol-scoped, matching the exchange's order-query key. The adapter retains
foreign client IDs and
validates symbol, side, type, original/executed quantities, price/stop-price
shape and open status before returning evidence.

The report distinguishes:

- **Matched:** exact client/exchange IDs, symbol, side, order type, quantity,
  executed quantity, price, stop price and open status agree.
- **Missing local:** a durable OMS open order is absent from the exchange's
  account-wide open-order snapshot.
- **Mismatched:** the client ID identifies a local open order but one or more
  exchange fields differ.
- **Untracked exchange:** a UUID client ID has no corresponding local open
  order in the selected journal. It may belong to another strategy or be a
  stale exchange order whose local order is already terminal.
- **Foreign exchange:** the client ID is not an Apexes UUID, preserving manual
  or third-party orders rather than silently filtering them out.

The selected coherent journal is inspected before and after the network
request. The report is rejected if the durable order snapshot changes or the
bounded collection window expires. `is_exact()` is true only when every local
open order matches and there are no missing, mismatched, untracked or foreign
exchange orders.

This API does not mutate OMS/EMS state, cancel orders, or authorize live
startup. It is an account-inventory diagnostic, not an exchange-side fence or
full trade/wallet reconciliation. The existing recovery evidence workflow
continues to require a quiescent account with no open orders before it can
produce recovery evidence. A positive production drill must still validate
real credentials, complete account visibility, terminal trade history,
wallet balances and the full OMS/EMS recovery lifecycle.
