# 6.3 — Post-trade risk and compliance reporting

This opt-in increment reports the shared Spot account capital ledger, not
the legacy managed OMS, an exchange statement or regulatory compliance.
The caller selects the stable account identity; access control and
retention of report artifacts are the caller's responsibility.

## Report contract

Call `AccountCapitalStore::post_trade_report(account)`. The report is a
versioned serializable value for the complete genesis-to-current-head
journal, not an arbitrary time range. The existing journal lacks
execution timestamps; sequence is the only ordering asserted.

The report reads the same account row under the same PostgreSQL lock as
cooperating writers, reconstructs immutable genesis, verifies consecutive
operation ordinals and every replayed outcome, and compares the final
state to the persisted head. It then independently checks each native
asset's opening + gross received - gross spent - fees = closing quantity
and the exact set of fills linked to reservations. Repeated operation IDs
do not add a journal row; an applied exact repeat of a fill under another
operation ID is counted separately but never adds turnover or fees.

The report includes opening and closing balances, gross spent and received
by native asset, fees by native asset, unique and repeated fill counts,
working order count, last successful reconciliation sequence, applied,
refused and frozen operation counts, and exceptions identified by ordinal,
operation UUID, command kind and whether the operation first froze the
account. It retains the actual journal outcomes, not guessed explanations.
A refusal is not necessarily a risk-limit breach; a frozen fill is
unresolved evidence, not a booked execution. A frozen report is not
permission to resume, nor evidence of complete exchange activity.

For risk-bound accounts, the pinned portfolio policy, closing worst-case
exposure, independent per-asset peaks and peak weighted exposure include
pending gross receipts, with no pending spend netting. These are accepted
state peaks (not attempted breach magnitudes) at fixed policy weights;
they are not live mark-to-market values. An unbound account has no
exposure report, rather than an invented zero-risk conclusion.

## Integrity and operational bounds

SHA-256 covers a domain label, account, exact persisted genesis and each
ordered operation sequence, UUID, command and outcome text. Each field
has an unsigned 64-bit big-endian byte length prefix; sequence uses
signed 64-bit big-endian encoding and UUID uses its 16 raw bytes.
Compare the digest to an independently retained report for the same
prefix; it is not a signature or protection against a database
administrator rewriting all evidence.

The complete report refuses a head beyond 10,000 operations or a combined
64 MiB genesis/state/journal text budget. There is no silent truncation
or pagination masquerading as a full report. The cooperating account
row is locked during replay, so use an appropriate quiescent reporting
window. Bounds are not a wall-time guarantee. The ordinary verify API
does not impose the reporting bounds. No trading command, DB migration,
repair, exchange query or new policy is introduced.

## Qualification

```sh
cargo test --locked -p apexes-oms --test post_trade_report -- --ignored --test-threads=1
```

The existing PostgreSQL-backed CI suite includes these tests. The fixture
covers an accepted exposure cap, a refused competing reservation,
multi-asset fees, exact operation retry, fill repeat, terminal release,
reconciliation, conflicting execution freeze, subsequent frozen
operation, deterministic reopen, report serialization and rejection of
tampered outcomes, missing rows and oversized heads.

Remaining scope: integration with authoritative live execution journals,
external venue reconciliation, time-window reporting, historical market
marks, explicit recorded risk refusal reasons, independent signing and
regulatory policy/report delivery. No regulatory conclusion is asserted.
The authoritative feature row remains unchanged until full qualification.
