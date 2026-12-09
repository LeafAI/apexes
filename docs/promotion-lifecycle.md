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

The supervisor now requires an explicit promotion selection for every
mainnet live launch and carries it through the serialized `LaunchRequest` into
the engine launch configuration. Testnet, paper and backtest sessions remain
unpromoted. The operator launcher exposes the selected registry strategy name,
version, accepted validation receipt, ClickHouse URL and research-store path;
invalid or incomplete selections are refused before any process or credential
side effect.

Before entering the live loop, the engine reads the selected strategy source
once, compares those exact bytes with the registry version, reloads the
retained research artifacts and accepted walk-forward receipt, and derives the
runtime identity from the actual engine executable SHA-256. It computes the
configuration binding from the validated launch configuration while excluding
only per-process identity, connection endpoints/credential references and the
strategy file path (the source bytes have their own independent digest). The
engine then acquires the matching active-release lease and builds the running
Drift strategy from those same in-memory source bytes and registry parameters.
It verifies the constructed strategy's parameter snapshot and, when restoring
a checkpoint, the scoped configuration fingerprint. A missing, stale,
changed or superseded binding fails startup before the live loop. The lease is
retained until the complete live session returns, then released by dropping its
dedicated PostgreSQL connection.

The lease serializes promotion changes; it does not authenticate the operator,
verify process memory or attest the host. Authenticated approval/activation
ingress, independent historical-dataset qualification and live
rollback/position reconciliation remain separate production requirements.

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


2026-12-05: supervisor-to-engine mainnet promotion selection is now mandatory
and the engine pins the actual executable, validated launch configuration,
retained accepted walk-forward evidence, registry source/parameters and active
journal generation before starting the live loop. The selected source bytes are
read once and reused for Drift strategy construction; the runtime lease remains
held until session termination. Launch-config tests (20), supervisor launch
tests (30), UI launcher tests (16), promoted-source digest refusal test,
formatting and strict workspace checks are tracked with PR CI. This does not
close F07.01: authenticated approval/activation ingress, independent historical
dataset qualification and live rollback/position reconciliation remain open.

## Authenticated local promotion control (#264)

The `apexes-promotion-control` executable serves an independently
selected, validated live launch and intended engine binary. It never
starts an engine, resolves exchange credentials, or places orders.
The service accepts only a loopback bind. For a remote operator use a
separately authenticated encrypted tunnel and trusted local provisioning;
do not expose the plaintext listener publicly.

Provision the existing PostgreSQL promotion schema using the migration
principal, then give this service the restricted runtime principal. It
requires `PromotionStore::new_runtime` rather than creating tables on
startup. Use an already provisioned ClickHouse registry with a read-only
principal; the registry connection runs no DDL. The launcher, binary,
research artifacts, registry and database are trusted administrative
inputs, not HTTP request fields. The launch file is bounded to 1 MiB
and the strategy file to 4 MiB. Supply the actual absolute path to the
intended engine executable, not the control executable.

Configure `APEXES_PROMOTION_TOKENS` with distinct named credentials
(`name:operator:token`, comma-separated). Provision secrets outside
shell history and logs. For example, with a securely provisioned
environment and separate named approver/activator:

```sh
apexes-promotion-control --launch /trusted/launch.json \
  --engine /trusted/bin/apexes-engine --approver reviewer \
  --activator operator --bind 127.0.0.1:8765
```

The explicit approver and activator allowlists must be disjoint,
nonempty, and correspond to actual configured named operators.
Legacy shared tokens, viewer credentials, absent authentication, and
non-allowlisted names have no promotion authority. Authenticate using
the normal bearer header. Authentication is checked before JSON
extraction; request bodies are limited to 4096 bytes.

- `GET /promotion/selection`: returns the exact release binding, its
  domain-separated SHA-256 digest (`release_sha256`), the current
  journal generation and optional active/previous release digests.
  Only allowlisted operators can inspect this selection.
- `POST /promotion/approve`: requires `operation`, `approval_id`,
  `reason`, `action` ("promote" or "rollback"),
  `expected_generation`, `expires_at_ms` (UTC epoch milliseconds)
  and the independently reviewed `release_sha256`.
- `POST /promotion/activate`: requires a distinct `operation`,
  `approval_id`, `action`, `expected_generation` and
  `release_sha256`. The operator must match the activation allowlist.
  Actor and approver are derived from authentication, never supplied
  in the body. Unknown request fields are refused.

Every operation reloads the exact registry version, accepted retained
validation receipt, canonical launch configuration, strategy source and
actual engine executable digest. It refuses any difference from the
requested release digest. Approval expiry, exact binding, expected
generation, distinct actor/approver, and rollback eligibility are
enforced atomically by the existing journal with database time.
An in-flight live runtime lease still blocks mutation. A single
operation is admitted at a time in this service; concurrent operations
return 503 rather than accumulating a queue. PostgreSQL lock and
statement timeouts are 5 and 30 seconds respectively.

A successful mutation returns a historical `journal_decision: applied`;
it is not proof of a running engine or fresh authorization after later
journal changes. Refused journal decisions and changed selections
return 409; unavailable evidence, database failure or uncertain outcome
return 503. Retry an uncertain result with the identical operation ID,
actor and evidence and inspect the current generation. The journal's
exact-operation deduplication is retained; do not reuse an operation ID
with new evidence. Read and successful mutation responses use no-store.
Accepted and refused journal commands retain authenticated actor identity
in the existing durable audit history. Authentication failures do not
write to the promotion journal.

The service authenticates trusted configured identities; it is not
host attestation, a general user directory, release deployment, or
a substitute for protecting the database and underlying artifacts.
Real production datasets, remote operator deployment, live rollback
and position reconciliation still require qualification. HTTP tests use
an injected journal backend to cover authorization and wire admission;
the existing registry tests cover actual receipt validation and journal
replay independently.

The [request admission and cancellation fence](superpowers/specs/2026-12-08-apexes-promotion-admission-fence.md)
acquires the single-operation slot before body extraction, bounds body
reading to three seconds, and retains admission until an authenticated,
validated backend operation actually terminates even if the caller
disconnects. An uncertain response still requires exact-operation
reconciliation, not a fresh mutation.

## Runtime lease liveness and dispatch fencing

The runtime lease uses a detached, dedicated PostgreSQL connection before
requesting the session-level advisory lock. A canceled or refused acquisition
cannot return a locked session to the pool. It remembers the original
backend PID and exact 64-bit key and probes the matching granted exclusive
advisory lock via that same connection. A failed, false or canceled probe
permanently invalidates that lease; it never reconnects or reacquires a lock
on behalf of a running engine.

The engine requires a successful initial probe before exposing its control
endpoint or beginning live recovery. A market-independent monitor probes
once per second with a one-second timeout. Successful observations extend
a monotonic dispatch deadline to three seconds from **probe start**, not
receipt time. An expired or lost deadline cannot be renewed. New OMS
submissions, including explicit flatten/Spot-unwind paths, and order
amendments are fenced at admission and at final dispatch even if the
monitor stalls. A failed probe latches the managed kill switch and the
existing cancellation path remains available. The monitor does not initiate
a liquidation, revive authority, or deliberately release a still-held lock
while the halted session is cleaning up. A normal session exit retires
authority and tears down its monitor/connection.

This is a bounded **detection and local admission** mechanism, not an
atomic exchange fencing token. An order already in flight or dispatched
between database loss and its detection can still complete. A database
failover or network partition can release the old lock before the engine
observes the loss. Do not treat acquisition of a successor lease as evidence
that the old process is stopped or its positions and orders are reconciled.
An operator must confirm the old engine has stopped, recover any uncertain
orders and reconcile positions before starting a successor or rollback.
Actual live rollback/position reconciliation and independent historical
dataset qualification remain outstanding.

Tests exercise exact lock readback, explicit unlock, backend termination,
canceled acquisition, idle monitor fault and timeout, startup refusal,
monotonic expiry, and OMS mutation refusal with cancellation preserved.
PostgreSQL tests are synthetic and use the existing hosted service fixture
(or a separately provisioned private PostgreSQL database via
`APEXES_PROMOTION_LEASE_POSTGRES_URL`). They do not contact an exchange.
