# F06.02 — Shared-account Spot exposure limits

The opt-in `apexes_risk::portfolio` policy is composed with the durable
F06.01 account capital ledger. Existing managed live and backtest
submission paths are unchanged.

## Policy and exposure

Initialize a canonical account using
`AccountCapitalStore::initialize_with_limits`. The immutable genesis
binds native per-asset quantity caps, fixed nonnegative risk valuation
weights in a common risk unit and a maximum weighted portfolio exposure.
Every funded or acquired asset must have an explicit limit. At least one
weight must be positive; a zero weight is an explicit risk-policy decision
such as excluding the settlement currency from the weighted limit, never
an implicit fallback. Native caps still apply to zero-weight assets.
Opening balances must themselves satisfy the policy.

For each asset, worst-case exposure equals filled account balance plus
the sum of maximum remaining gross receipts across all working orders.
Pending spends are not deducted: receipt and spend execution ordering
can differ, and an expected sale is not protection until filled. Sum
these native exposures multiplied by the pinned weights for the
common-unit limit. This is a conservative Spot inventory exposure model,
not margin, leverage, dynamic mark-to-market VaR or correlation risk.

## Atomic admission and reconciliation

- Risk-bound accounts require `ReserveExposed` with a maximum gross
  receipt alongside the fee-aware capital budget. The caller must bound
  actual execution quantities and prices; unbounded orders are not
  qualified. An ordinary reservation cannot bypass the policy.
- The account row lock serializes both checks and their persistence.
  Refusal commits only the journal evidence, not a new reservation.
  The existing policy cannot be replaced or silently removed.
- Each authoritative partial fill consumes the pending gross receipt and
  changes actual filled balances using native fees. Identical fill IDs
  cannot consume exposure twice. An execution exceeding its bound
  freezes admission; a cancellation request does not release exposure.
  Only complete terminal evidence releases remaining exposure.
- At an independently reconciled quiescent boundary submit
  `Reconcile` with complete native balances, all possibly working order
  IDs and all fill IDs since genesis. Exact agreement is retained;
  disagreement durably freezes the account. This does not infer
  corrections, adopt unknown orders or reopen a frozen ledger.
- Restart verification reconstructs the immutable policy, all exposure
  transitions and their verdicts from the capital journal. Existing
  non-risk accounts retain their previous serialization and behavior.

## Qualification

```sh
cargo test --locked -p apexes-risk portfolio
cargo test --locked -p apexes-oms account_capital
cargo test --locked -p apexes-oms --test account_capital -- --ignored --test-threads=1
```

Tests cover native and weighted caps, no speculative spend netting,
partial fills and fees, ordinary reservation refusal, terminal release,
concurrent risk refusal despite sufficient cash, immutable limits,
recovery and durable reconciliation freeze. The PostgreSQL test uses
two independent pools and restores a new client from retained evidence.

## Remaining boundaries

Fixed weights are deliberately not live price marks. Dynamic marking,
price staleness, mark-dependent limits, leverage and cross-margin
exposure require further qualification. This module trusts the caller
to obtain complete authoritative opening, fill and terminal evidence and
to coordinate a quiescent reconciliation boundary. A mismatched or stale
snapshot conservatively freezes rather than allowing uncertain admission.
No automatic policy update, balance correction or unfreeze is provided.
The real exchange adapter, canonical account identity and atomic coupling
to live OMS dispatch/fill persistence remain open, as does end-to-end
multi-strategy live qualification. A prior journal operation result is
historical evidence, not renewed authorization to dispatch after a freeze.
The authoritative feature row remains unchanged.

## Read-only exposure review

`PortfolioLimits::review` returns a per-configured-asset breakdown of
filled balances, gross pending receipts, worst-case native quantity, native
cap, pinned weight, weighted contribution and native breach flag, alongside
the aggregate weighted cap and breach flag. All simultaneous breaches are
reported; unknown assets, negative amounts and arithmetic overflow refuse
review instead of returning partial evidence. An absent asset in the supplied
maps is zero within that supplied snapshot, not independently verified
exchange absence. `AccountCapitalState::exposure_review` reuses the ledger's
existing pending-receipt integrity checks, including after a partial fill.
No admission rule is changed; the original `check` remains authoritative
for the opt-in policy. A review is not freshness, external reconciliation,
margin valuation or permission to trade.

2026-12-03: 88 risk unit tests and 47 OMS unit tests passed, including
60 native/weighted boundary combinations and partial-fill reconciliation
of filled versus pending exposure. Strict all-target Clippy passed for both
crates. The 23 service-dependent OMS tests were not executed locally.

The concurrent portfolio admission integration test also passed against
an isolated PostgreSQL 17 qualification cluster with two independent pools.
The review agrees with persisted filled and gross pending receipts after
competing admissions, partial fill and restart, and remains descriptive
when reconciliation freezes the account. The local override is guarded
by the disposable socket-only qualification cluster contract. The other
service-dependent OMS tests were not executed locally.
