# F07.01 — Evidence-bound release authorization

Production release authorization is independent of the legacy research
`VersionStore::set_current` pointer and backtest-only canary comparator.
A research winner is not permission to deploy.

## Verified release

`VerifiedRelease::load` validates a retained walk-forward receipt with
the existing validation loader. The aggregate verdict must be Accepted;
the stored strategy source and computed SHA-256, final frozen parameter
selection, exact configuration bytes and runtime identity must match the
intended release. The resulting binding includes the registry strategy
and version, the source digest, selected parameters, configuration and
strategy artifact IDs, validation plan and receipt IDs, frozen selection
and final holdout dataset ID. The plan and receipt bind all other
training, forward and stress datasets and verdicts transitively.

The caller must read the actual release inputs afresh before approval,
activation and deployment. The opaque verified value is evidence of
validation at construction time, not a guarantee against later changes
in the caller's runtime environment. Research execution and approval
ingress must be trusted; content-addressing is not a signature.

## Authorization journal

`PromotionStore` uses PostgreSQL, serializing each strategy's stream
under a row lock. The initial state has no active release. An explicit
approval records an ID, approver, reason, exact binding, action, expected
generation and expiration. Activation requires a separate actor, current
generation, unexpired matching approval, and exact verified release.
Forward promotion requires a strictly newer version. Rollback requires
a new explicit rollback approval for the exact immediately previous
release, not an arbitrary historical version. Either transition advances
the generation and invalidates all earlier approvals.

Every well-formed journal command retains its database timestamp,
evidence and decision. Stable operation IDs return the original verdict
on exact retry and refuse conflicting retries. A successful retry is
historical evidence, not new authorization. The active generation and
previous binding are reconstructed by replay, checking contiguous
ordinals and every retained decision. This is not a tamper-proof external
audit log; database access and authenticated operator roles are external
responsibilities.

## Runtime promotion lease

`PromotionStore::acquire_runtime_lease` requires the exact verified release
binding to be the current active journal binding, then holds a strategy-scoped
PostgreSQL session-level advisory lock on a dedicated connection for the
lifetime of the returned `PromotionLease`. Mutation paths acquire the matching
transaction-level lock, so new approvals and activations for the same strategy
wait until the live process explicitly releases or drops the guard. No
long-lived database transaction is held. A stale or superseded binding is
refused. `inspect` is a repeatable-read, read-only snapshot and does not create
an empty stream for an unknown strategy.

The caller must hold the lease for the complete live-session lifetime and
must freshly verify the on-disk strategy/configuration and retained validation
evidence before acquisition. The lease serializes promotion changes; it does
not authenticate the operator, verify process memory, or itself wire the
supervisor/engine launch path. Dropping the guard closes its dedicated database
connection and releases the advisory lock.

## Qualification

```sh
cargo test --locked -p apexes-strategy-registry promotion
cargo test --locked -p apexes-strategy-registry --test promotion_evidence
cargo test --locked -p apexes-strategy-registry concurrent_activation_and_rollback_replay -- --ignored
cargo test --locked -p apexes-strategy-registry runtime_lease_pins_active_release_until_process_stops -- --ignored
```

The synthetic but real Drift replay fixture exercises an accepted
walk-forward receipt and mismatched source, parameters, configuration
and runtime. Journal tests exercise missing, expired, stale and changed
approvals, separation of actor and approver, explicit rollback, concurrent
clients, idempotency, restart, read-only inspection and runtime lease
serialization. Hosted CI runs ignored registry tests with both database
services.

## Remaining production scope

The runtime lease API now provides a fail-closed active-binding check and
serializes promotion changes while a caller holds the guard. It is not yet
wired into every supervisor/engine live launch. Authenticated operator
identity and role enforcement, binding the actual executable/configuration at
dispatch, independently qualifying historical datasets and live
rollback/position reconciliation remain open. There is no deployment side
effect in this module.

## Portable historical authorization audit

`PromotionStore::export_audit` reads a strategy's historical prefix in a
repeatable-read, read-only PostgreSQL transaction. An absent stream exports as
an empty, non-authorizing history; it does not create a stream or alter the
authorization journal. The export is bounded
to 10,000 entries and 32 MiB of raw operation/entry text. Preserve its
`AuditSelection` (strategy, sequence and SHA-256 digest) independently of the
serialized `PromotionAudit` JSON. The digest binds the strategy, each ordinal,
operation identity and exact retained entry bytes using length framing.

```sh
cargo run --locked -p apexes-strategy-registry --bin verify-promotion-audit -- \
  selected-audit.json promotion-audit.json
```

The verifier bounds the selection to 4 KiB and bundle to 128 MiB, checks
contiguous ordinals, distinct operation identities, matching strategy and
replayed historical decisions, then matches the independently selected digest.
It emits historical state and applied/refused counts, not a fresh approval,
artifact revalidation, deployment authorization or externally authenticated
attestation. A valid historical prefix remains historical after later changes.
Transfer sensitive journal contents securely.

2026-12-03: 13 registry unit tests and one real synthetic validation receipt
integration test passed; the new export test passed against a disposable
socket-only PostgreSQL qualification cluster. Strict all-target Clippy and
formatting passed. Seven pre-existing service-dependent tests were not run
locally. Live deployment enforcement and actual rollback remain open.

Use `PromotionAudit::encode(&selection)` for a verified, bounded wire bundle;
the encoder refuses a mismatched selection and caps serialized output at
128 MiB, including JSON escaping. The offline CLI also passed an end-to-end
check with an actual PostgreSQL-exported empty historical stream, refusing
an independently mismatched digest and oversized selection without stdout.
The nonempty promotion/rollback replay fixture and database export/extension
case remain separately qualified. Final local results: 13 registry unit,
one validation receipt integration and two disposable PostgreSQL tests passed;
strict all-target Clippy passed.


2026-12-03: runtime lease qualification passed against local PostgreSQL. The
lease blocks a competing activation, permits read-only inspection during the
lease, rejects a superseded binding, and releases the advisory lock both by
explicit release and guard drop. All three ignored promotion/PostgreSQL tests,
13 registry unit tests, formatting and strict all-target registry Clippy passed.
Supervisor/engine launch wiring remains open.
