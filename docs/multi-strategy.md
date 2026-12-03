# F06.03 — Shared-account strategy ownership and attribution

The opt-in account capital ledger supports fixed per-strategy Spot
inventory partitions under the F06.02 account risk policy. Existing
single-strategy live OMS and deployment paths are unchanged.

## Opening inventory and identity

Initialize with `AccountCapitalStore::initialize_orchestrated` using
opening account balances, portfolio limits, strategy IDs with native
asset balances, and positive fixed common-unit reference marks for every
asset covered by the policy. All opening inventory must be assigned
exactly once. Reopening with different configuration is refused.

Use `StrategyCapitalClient::bind` to establish a stable identity for
a cooperating strategy. The client exposes verified inspection,
reservation and cancellation requests. Trusted account ingestion
handles authoritative execution and terminal evidence. This is a
programming interface, not an authentication boundary.

## Admission and accounting

Reservations use the same account-row transaction. Each strategy must
have its own available spend and fee assets; the account must also meet
capital and filled-plus-pending exposure limits. Executions update both
account and owning strategy balances, including fees. Cancellation
requests are limited to owned orders. Conflicting execution evidence
freezes account admission; duplicate identical fills have no second
effect.

Each projection includes opening and current inventory, available
capital, owned orders and fills, native fees and net change in inventory
value at the fixed common reference marks. This includes fees but is
not realized cost-basis P&L or live mark-to-market P&L.

## Recovery and qualification

The immutable genesis includes partitions and marks. Every accepted
transition reconciles total strategy inventory to the account balance.
Journal replay reconstructs ownership, reservations and exposure.
Existing non-orchestrated accounts retain their previous serialization
and behavior.

```sh
cargo test --locked -p apexes-oms --test strategy_attribution -- --include-ignored --test-threads=1
```

Tests cover opening inventory validation, missing marks, unregistered
strategies, isolated spend and third-asset fees, shared risk refusal,
cancellation ownership, duplicate fills, reference P&L, restart and
concurrent independent clients.

## Remaining production scope

This is an offline/cooperating-client increment. Live strategy scheduling,
authenticated identity, atomic integration with actual OMS dispatch and
exchange fill persistence, authoritative reconciliation, strategy
checkpoints, transfers and realized cost-basis P&L remain outstanding.
The authoritative F06.03 feature row is unchanged.

## Coherent account attribution review

`AccountCapitalStore::attribution_review(account)` derives every strategy
projection from one replay-verified account state. The result retains the
frozen flag, common reference marks, opening/current native inventory,
aggregate native fees and reference P&L, and all strategy order/fill details.
It checks complete ownership counts and independently reconciles summed
strategy reference value to account reference value. Overflow, missing
partitions, incomplete ownership or inconsistent valuation refuse the review;
there is no inferred attribution or correction. This account-wide interface
is for trusted readers, not a strategy authentication boundary. It exposes
historical local evidence rather than live exchange completeness or current
execution authority. Large retained journals remain subject to existing
ledger replay costs.

2026-12-03: 47 OMS unit tests and all three strategy attribution integration
cases passed, including both service-dependent cases on a disposable
socket-only PostgreSQL 17 qualification cluster. The extended restart
case verifies exact account/strategy value and fee reconciliation before and
after restart. Strict all-target OMS Clippy and formatting passed.
