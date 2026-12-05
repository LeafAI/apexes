# Account-wide Spot trade-history reconciliation

`apexes_live_trading::inspect_account_trades` compares the authenticated
exchange trade history for every explicitly selected Binance Spot instrument
with the fills in one independently selected coherent OMS/EMS journal. The
report is read-only: it never inserts, deletes, repairs, acknowledges or
reclassifies a fill, and it does not authorize live startup.

Binance `GET /api/v3/myTrades` is symbol-scoped. The adapter therefore queries
each selected symbol independently, starting at trade ID zero and advancing
`fromId` by one past the greatest ID in each full page. It requests at most
1,000 rows per page and validates strictly increasing per-symbol IDs, symbol
and order identities, side, price, quantity, commission and timestamp. It
rejects duplicate IDs, malformed pages, non-success responses, pagination
overflow, more than 8,192 total trades, or collection taking longer than the
60-second inspection deadline. An adapter that cannot provide complete
oldest-first evidence must return an error; it must not substitute a recent
page or an empty list.

The report distinguishes exact matches, local journal trades missing from
the exchange response, local trades whose exchange attributes differ,
exchange trades attached to a locally known order but absent from its fill
journal, and trades whose exchange order is not represented by a local order.
Trade IDs are compared within their symbol, not as account-global IDs. The
selected coherent journal is inspected before and after collection; changes
to its envelope, orders, fills, capture, accepted intents or delivery order
invalidate the result.

The API only covers the symbols supplied by the selected instrument scope.
Symbols are queried sequentially; Binance does not provide a cross-symbol
snapshot fence for this workflow. A trade can occur while collection is in
progress or after one symbol has been queried. Accordingly, `is_exact()` means
only that the captured response set agrees with the selected journal during
the recorded observation window; it is not a point-in-time account guarantee,
not a trading authorization and not a substitute for a fenced user-data-stream
reconciliation. The Binance endpoint documentation describes `fromId`
pagination and its
1,000-row maximum, but this diagnostic is not an independent archive, a
retention guarantee, or proof that an exchange can serve every historical
trade forever. Account permissions, exchange availability, historical data
availability, and the configured instrument scope remain external
assumptions. A capacity/deadline failure is an inconclusive refusal, never an
exact reconciliation. A positive production qualification still requires
real-credential drills and independently retained evidence.

See the [Binance Spot account trade list API](https://developers.binance.com/docs/binance-spot-api-docs/rest-api/account-endpoints#account-trade-list-user_data)
for the current request contract.


The coherent Spot recovery collection now invokes this reconciliation after
its account-wallet observation and before sealing the portable collection
receipt. It refuses to retain a receipt unless the complete exchange trade set
exactly matches the selected durable OMS fills. The receipt retains the
trade rows, owner fingerprint, venue/asset scope, completeness marker and
query window, all under the collection checksum. Offline receipt inspection
verifies the retained shape and digest; it does not query the exchange again.
