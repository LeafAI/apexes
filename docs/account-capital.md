# F06.01 — Shared account capital reservation ledger

The opt-in `apexes_oms::account_capital` module provides a durable
reservation primitive for cooperating strategy clients of one Spot account.
It does not replace the existing single-strategy managed OMS, change
exchange submission, or enable multi-strategy live deployment.

## Account identity and opening funding

Use one independently reconciled opening balance per canonical venue
account identity, in the same trusted PostgreSQL database and schema for
all clients. The opening balance must exclude funds unavailable to this
ledger, including any externally encumbered capital. Initialize once
using `AccountCapitalStore::initialize`; subsequent initialization is
idempotent only with identical funding. There is no implicit balance
refresh, external transfer, reset or unfrozen recovery API.

Every command runs in a transaction holding the account row lock.
Separate processes and connections using the same account identity
therefore cannot simultaneously spend the same available balance.
Available capital is the sum of current ledger balances less all
nonterminal reservations, per native asset. There is no conversion
between assets or use of nominal portfolio value as available funds.

## Bound strategy command surface

`StrategyCapitalClient::bind` verifies the account journal and fixes one
strategy identity for the client's lifetime. Its `reserve`, `record_fill`,
`record_fills`, `request_cancel`, and `confirm_terminal` methods are the only strategy-scoped
command surface; callers do not pass a strategy name on each transition.
Operation IDs are derived from the account, strategy, command domain, and
stable order/fill identity. A restart or uncertain commit can therefore retry
the same operation without generating a new journal effect. Terminal IDs also
commit to the complete sorted fill set, so a retry with incomplete or changed
execution evidence cannot reuse a prior terminal receipt.

`record_fills` applies a bounded authoritative order snapshot as one journal
transition. A conflicting duplicate fill ID or over-budget member freezes
the account without committing earlier members of the batch. Identical
duplicate rows are canonicalized away, and the batch
operation identity is stable regardless of input ordering.

`request_cancel` is deliberately not a release operation. `confirm_terminal`
requires the exact complete account-wide fill identity set and releases only
the remaining reservation after the ledger validates it. Clients must pass
venue-authoritative executions, including every native fee debit; a caller's
strategy identity is bound at client construction and cannot be changed by a
per-command argument.

The client also exposes `available_balances()` and `reservation(order)` as
strategy-scoped recovery reads. The latter returns the same durable order
reservation after a process restart, including its complete fill identities,
cancellation marker and terminal state. An order owned by another strategy
is reported as absent rather than leaking its reservation details.

A typical cooperating-client lifecycle is:

```rust
let client = StrategyCapitalClient::bind(store, account_id, strategy_id).await?;
let admission = client.reserve(reservation).await?;
if admission != CapitalOutcome::Applied {
    return Err("capital admission refused".into());
}
// Dispatch is owned by the integrating application, not this ledger.
client.record_fills(order_id, authoritative_execution_batch).await?;
client.request_cancel(order_id).await?; // does not free capital
client.confirm_terminal(order_id, complete_account_fill_ids).await?;
```

This API makes journal retries stable and strategy-scoped, but the caller
still owns exchange dispatch ordering and must not treat a reservation as a
proof that the exchange accepted an order.

## Reservation, fill and terminal boundaries

- Reserve an immutable order ID, stable strategy identity, spend asset,
  receipt asset and per-asset maximum budget **before dispatch**.
  Include possible spend-side and third-asset fees; never reserve less
  than the maximum admitted execution cost.
- Record authoritative fills with stable account-wide execution IDs,
  gross spent/received quantities and actual native fees. Consume both
  ledger balance and the remaining reservation for debits; receipt-side
  fees reduce the received credit first. Surplus fee debit must also
  be reserved. Duplicate exact execution evidence has no second effect.
- A cancellation request leaves the full remaining reservation intact.
  Release only on authoritative terminal evidence with the complete
  matching fill ID set. An incomplete set refuses release.
- A conflicting, unknown, late or over-budget authoritative fill
  freezes the entire account. No further new transition admits capital;
  prior balances and reservations remain available for forensic replay,
  not for trading. The command and freeze outcome are retained.
- Retry uncertain commits with the same operation UUID and exact
  command. The journal returns the original outcome, never reapplies
  its effect. A reused UUID with different evidence is an error.

## Recovery and qualification

`AccountCapitalStore::verify` replays every journal command from the
immutable opening state under the account lock and compares every
outcome, ordinal and final state. A mismatch is a hard error, not an
automatic repair. Restart clients must verify before admitting work.
Test commands:

```sh
cargo test -p apexes-oms --locked account_capital
cargo test -p apexes-oms --locked --test account_capital -- --ignored --test-threads=1
```

The PostgreSQL fixture uses independent pools racing for insufficient
shared funding, simultaneous identical fill retries, restart, cancel
ambiguity, terminal release, subsequent reservation, durable breach
and replay corruption detection. Pure tests cover multi-asset fees,
late or conflicting fills and shared discount-asset contention.

## Remaining production boundaries

This is a cooperating-client ledger, not an exchange account lock.
Canonical credential/account mapping, authoritative opening and terminal
evidence, stable fill identities, actual exchange reconciliation, and
atomic coupling to OMS submission/fill/terminal persistence must be
qualified before any live use. Uncoordinated trading, withdrawals and
external balance changes are not modeled; clients must not bypass the
allocator. A freeze requires independently audited recovery; there is
no automatic unfreeze. The full retained state/journal is intended for
bounded qualification workloads; compaction and large-account
operational testing remain outstanding. No existing production feature
row is promoted by this increment.

## Read-only capital review

`AccountCapitalStore::capital_review(account)` returns a replay-verified
snapshot of native balances, remaining reserved amounts, cancellation-pending
reserved amounts, unencumbered balances and reservation ownership by strategy.
Cancellation-pending capital is a subset of reserved capital, never an
additional debit. Terminal evidence releases it; a frozen ledger preserves
encumbrances but suppresses unencumbered values. Negative or inconsistent
budgets and arithmetic overflow refuse the review. This is local ledger
arithmetic, not a claim of exchange availability or dispatch authorization.

2026-12-03: 48 OMS unit tests, one concurrent capital admission/restart
integration test and all three strategy attribution integration cases passed
(the service-dependent cases ran on isolated PostgreSQL 17). Strict all-target
Clippy and formatting passed. Live dispatch integration remains open.
