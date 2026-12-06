# F04.05 — runtime application of retained Spot-ledger recovery

## Goal

A coherent strategy restart must not restore the strategy checkpoint while
silently constructing a fresh, flat `PortfolioLedger`. The exact retained
observation capture and OMS fill journal must reproduce the ledger state that
was selected at the checkpoint boundary, and that candidate must agree with
the independently reconciled exchange wallet and positions before the durable
one-time startup claim is consumed.

## Preparation and claim ordering

1. The manager performs a read-only coherent snapshot inspection while the
   current one-time predecessor claim and reconciled OMS/EMS watermarks remain
   unchanged. Inspection requires the same managed Reconciling gate, exact
   fill/notification/terminal delivery watermarks, no pending delivery, no
   open orders, no reservations, and the exact bound Spot scope as the later
   claim operation.
2. Require the retained capture bytes. Decode and validate its observation
   receipt; its predecessor must equal the independently selected predecessor
   checkpoint cursor and its through cursor must equal the selected coherent
   checkpoint cursor.
3. Rehydrate every selected OMS fill without rounding. Restore the complete
   retained opening Spot ledger, replay bounded observations and fills in
   their exact retained prefix order, and require byte-/value-exact closing
   ledger evidence equality. Missing opening ledger, missing fill prefixes,
   unsupported scope, duplicate fills, incomplete journal coverage or any
   mismatch fails before the claim.
4. Compare the reconstructed closing ledger scope, balances and positions
   against the independently reconciled startup `LiveTradingConfig`. This
   includes nonflat Spot positions and base-asset balances, not only quote cash.
5. Validate and restore the strategy checkpoint into its isolated candidate;
   re-encode and require exact checkpoint bytes. Validate the complete selected
   EMS lifecycle and callback prefix against the preflight OMS snapshot.
6. Only after all candidates are prepared, consume the one-time coherent claim.
   The claim transaction independently revalidates the selected boundary.
   Compare its returned envelope, capture, orders, exact fills, accepted intent
   identities, delivery order and EMS snapshot against the read-only preflight.
   Any difference refuses startup.
7. Move the restored strategy, callback lifecycle and reconstructed ledger into
   the live runner. The unified loop validates the ledger scope, balances and
   positions again before using it; it must not replace it with a new ledger.

## Fail-closed requirements

- A coherent restart with no retained capture is refused before claim.
- A corrupt capture, mismatched checkpoint cursor, invalid fill row, incomplete
  fill-observation prefix, or unreproducible ledger is refused before claim.
- Exchange-reconciled balances and positions must equal the reconstructed
  closing ledger. No empty-position assumption is used to bypass this check.
- The post-claim snapshot must exactly match the preflight snapshot, including
  each fill field, not merely the fill count.
- The unified loop independently validates the restored ledger's instrument
  scope, balances and positions before processing events.
- Legacy strategy-only startup remains unchanged and does not receive a
  reconstructed ledger.

## Tests

- Unit tests restore one retained capture into an isolated ledger and compare
  exact closing evidence.
- Unified-loop tests accept exact restored scope/balances/positions and refuse
  mismatched balance or instrument scope.
- The PostgreSQL-gated coherent EMS restart test supplies the post-fill exchange
  wallet and position snapshot and verifies a second coherent generation starts
  with the retained ledger while completed callbacks are not replayed.
- Existing source, checkpoint, fee-history, opening-ledger, and exact fill-prefix
  refusal tests remain mandatory.

## Trust boundary and remaining work

This closes the in-memory strategy/Spot-ledger application gap for a selected
coherent boundary. It does not make the database claim and process memory update
one distributed transaction. A process crash after the durable one-time claim
commits but before the runner takes ownership of the prepared candidate remains
fail-closed and is not retryable through this API. Do not infer a repeatable
restart guarantee, external account/funding/deposit/withdrawal completeness,
or live-order permission from successful offline preparation. F04.05 remains
In Progress until crash-window recovery semantics and all external evidence
coverage are closed.
