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

## Independent historical dataset comparison

An accepted validation receipt does not authenticate the historical data.
For each selected release, obtain independent historical observation
manifests and content SHA-256 commitments for every dataset used by the
validation plan. Retain the original canonical manifest bytes and their
domain-separated selected-manifest digests. Do not generate the trusted
commitments from the candidate research store after the fact.

The read-only `verify-promotion-datasets` CLI loads the exact independently
selected accepted validation receipt and plan and enumerates its consuming
periods. It requires one selection entry for every fold-training,
fold-forward, final-training, holdout, and regime-stress period, with no
additional or duplicated role. Cost stress uses the same holdout dataset by
construction and is recorded separately. Repeated identical periods
require consistent commitments and are verified once.

Create a selection JSON with this shape (replace the example pins and
periods with the complete actual independently selected inventory):

```json
{
  "schema_version": 1,
  "validation_receipt": "<64 lowercase hex artifact ID>",
  "validation_plan": "<64 lowercase hex artifact ID>",
  "periods": [
    {
      "role": {"stage": "fold_training", "index": 0},
      "dataset_id": "<64 lowercase hex artifact ID>",
      "window": {"start_ms": 1767225600000, "end_ms": 1767312000000},
      "content_sha256": "<SHA-256 of exact dataset artifact content>",
      "manifest_sha256": "<selected manifest digest>"
    }
  ]
}
```

Role indices are zero-based actual plan indices. Other role values are
`fold_forward` (index), `final_training`, `holdout`, and `regime` (the
original scenario index, including intervening cost scenarios). Both
artifact identities and exact half-open window bounds must match the
retained plan. The selected source must use the observation-order schema
(version 2), and its day range must equal the minimal UTC-day cover of
the exact window. A partial-day window is not a claim of full-day source
coverage. The manifest verification checks the original event order,
stream/day partition count and digest, and identity policy if present;
an absent identity policy is reported as unverified.

Store manifests as `<selected-manifest-digest>.json` in an independently
retained directory. With the selection file's SHA-256 recorded through
an independent evidence channel, run from a trusted offline checkout:

```sh
cargo run --locked -p apexes-strategy-registry --bin verify-promotion-datasets -- \
  /trusted/research-artifacts selected-periods.json "$SELECTED_SELECTION_SHA256" \
  /trusted/selected-manifests > dataset-review.json
```

The verifier opens the existing research store without creating artifacts,
checks exact selection bytes before decoding, loads the complete retained
validation receipt, checks each exact dataset content hash, and replays
the selected manifest comparison natively. It limits selection size,
period count and aggregate compared input bytes. Any missing, substituted,
noncanonical or inconsistent evidence refuses the campaign without
emitting a successful report. Protect the input directories against
concurrent hostile mutation; this CLI is not a filesystem sandbox.

The report binds the selected receipt, plan, selection digest, all
periods, source declarations, ordered replay commitments, counts,
empty partitions, and identity-policy availability. It does not rerun
economic validation, establish upstream completeness, authenticate the
source or publication time, prove holdout blinding, or authorize
promotion. Actual independent historical provenance and live
rollback/position reconciliation remain separate acceptance requirements.

The real synthetic Drift walk-forward integration fixture exercises all
seven consuming periods, five distinct datasets, reused training
observations and cost stress. It verifies the native CLI output and
rejects wrong selection pins, missing/duplicate roles, substituted plans,
windows, datasets, content and manifests. Synthetic source commitments
are not historical exchange evidence.

## Account-bound mainnet configuration evidence

The canonical mainnet promotion configuration now includes a versioned
non-secret account scope, derived from the independently selected catalog
history and exact selected configuration receipt. A valid account with
identical instruments and risk limits is **not** interchangeable with a
different account, credential alias or selected configuration revision.
The account receipt digest binds all of those fields and the retained
configuration payload. Later appended catalog revisions do not change
an explicitly retained historical selection.

The release configuration artifact uses schema version 2 with a
`configuration` object and an `account_scope` object. The scope includes
the local catalog account UUID, network, exact revision number and
receipt digest. The inner configuration excludes process identity,
connection endpoints, credentials reference, source file location,
registry URL and full catalog history. The authenticated
`GET /promotion/selection` response exposes the same non-secret scope
alongside the existing release digest. Approval and activation still
reload the exact accepted receipt and compare its configuration artifact
with the same canonical bytes the engine uses at launch.

To prepare the new configuration artifact from a trusted mainnet launch
file (with its independently retained catalog selection), use the offline
native exporter. It does not connect to PostgreSQL, ClickHouse, the
market gateway or the exchange and needs no secrets:

```sh
umask 077
apexes-promotion-configuration --launch /trusted/launch.json > release-config.json
```

Retain the exact bytes, without adding a newline, as the research
configuration artifact. An independent reviewer with the raw SHA-256
pin can check the same export before retaining it:

```sh
apexes-promotion-configuration --launch /trusted/launch.json \
  --expected-sha256 "$SELECTED_CONFIG_SHA256" > verified-config.json
```

A mismatched digest, invalid catalog or non-mainnet launch produces no
configuration output. Exporting a new candidate digest is not independent
approval. Run validation and approval using the exact new artifact.

This is intentionally a mainnet evidence migration: existing
account-agnostic mainnet configuration artifacts and journal bindings
remain readable as historical evidence but cannot match a newly selected
mainnet launch. No silent fallback or historical journal rewrite is
provided. Obtain a new accepted validation receipt and authorized
promotion for the account-bound artifact. An old unscoped release is not
an eligible runtime rollback target under the new format. Plan migration
before deploying this engine. Existing unscoped Testnet/research
configuration bytes remain unchanged.

The catalog UUID is a local administrative identity, not an
exchange-attested account identifier. The operator must ensure the
credential alias resolves to the intended exchange account, the runtime
database is correct and the previous engine has stopped with its orders
and positions reconciled. This change does not itself qualify exchange
ownership, database routing or actual live rollback.

## Promoted runtime inventory handoff

A promoted Spot launch now performs a bounded pre-dispatch inventory
handoff while the original runtime promotion lease is explicitly fresh.
This applies to ordinary promoted restarts as well as rollback launches.
The normal unpromoted Testnet startup path is unchanged.

1. Reconcile the bound local order store.
2. Require explicit supported Spot known-order and foreign-order readback,
   with no local or persisted working orders. No unknown or foreign order
   is canceled by the handoff.
3. Read a typed authenticated Spot wallet snapshot; require every
   selected base and quote row explicitly, including zero balances.
   The bounded adapter rejects malformed/duplicate rows, invalid exact
   totals and requests taking more than five seconds. Reconstruct
   strategy-owned inventory from durable fills using the existing
   lifecycle baseline; never credit those fills to the wallet again.
4. Read a fresh typed snapshot in a distinct, nonoverlapping request.
   Require the selected base and quote amounts to agree exactly.
   Refuse cached, future, stale, missing, changed or locked selected
   amounts or insufficient owned inventory; ignore unrelated assets.
5. Repeat the order readback and verify that the exact persisted fill
   list and fill/terminal sequence checkpoints still match the initialized
   baseline. Do not reset or silently advance the baseline.
6. Confirm fresh promotion authority and both wallet timestamps again.
   Install a one-shot monotonic startup proof deadline, measured from
   the start of the first wallet request (30 seconds). The handoff
   does not release the trading gate. The existing market-data readiness
   transition must consume this proof before its deadline. If readiness
   is late or the proof is missing, the managed session faults and
   requires restart/reconciliation. Neither a second handoff nor an
   in-process proof renewal is permitted. Normal submission, flatten,
   and amend paths cannot bypass this unconsumed proof; cancellation
   remains available. After readiness the regular promotion lease
   remains continuously required; this one-shot proof is not a runtime
   wallet-refresh policy.

The entire handoff has a 30-second deadline; any failure halts startup.
There is no retry in place after the baseline has been initialized.
Private amounts and account identifiers are not emitted by this new
handoff path. The returned values are used only for the in-memory
ledger. An operator must confirm the old engine stopped and reconcile
uncertain orders before starting a replacement.

This is not an atomic venue snapshot or an exchange fencing token:
activity between observations, after the last readback, and on another
unmanaged process cannot be ruled out. The local inventory lease and
promotion monitor remain necessary. Actual mainnet rollback/position
reconciliation must still be independently qualified with authorized
live evidence; synthetic integration tests do not establish it.

## Historical dataset selection at admission

Mainnet approval and activation (including rollback approval) and each
promoted live startup now require an independently retained dataset
selection for the exact accepted validation receipt and plan. The
operator first prepares the account-bound configuration artifact and
runs the validation campaign. After acceptance, a separately selected
dataset manifest inventory can be attached to the launch:

```json
{
  "dataset_selection": {
    "selection_path": "/trusted/dataset-selection.json",
    "selection_sha256": "<independently retained lowercase SHA-256>",
    "manifest_directory": "/trusted/dataset-manifests"
  }
}
```

These fields belong inside the existing `promotion` object. The launcher
exposes the three fields and the supervisor checks their shape before
starting a mainnet process. Supply the original independent pin, not a
fresh hash computed from untrusted candidate bytes. The manifest names
must be their domain-separated canonical SHA-256 plus `.json`, as
required by the offline verifier described above.

The engine and authenticated control service use the same native
historical verification function. They independently read the selected
bounded JSON, reject a different release receipt or plan, and recompute
every consuming period from the retained research store and selected
manifests. A missing file, malformed selection, substituted manifest,
or mismatched campaign refuses admission. No serialized success
report is accepted as authority. The control selection response
includes the verified selection SHA-256, without disclosing local
evidence paths.

The new evidence paths and pin are intentionally not in the prevalidation
configuration artifact, which must be obtainable before the validation
receipt exists. Exact accepted dataset identities are already committed
by that release's immutable validation plan and receipt. Mainnet
configuration artifacts and existing journal bindings remain readable;
existing releases must now provide the independent dataset evidence
before a fresh launch or control operation. Unscoped testnet remains
unchanged; a supplied testnet selection is verified rather than ignored.

Use trusted directories and independently retained selection pins.
This is not proof of external exchange-source origin, historical
publication, holdout blinding, or live rollback success. It does not
authorize promotion on its own: the existing distinct role decisions,
active journal state and runtime lease remain mandatory. Native review
may take time for large datasets and is rerun rather than relying on a
mutable cache. The external source qualification gap remains open.

## Bind the release to the actual Spot account

A catalog account UUID and credential alias describe the selected local
configuration, not an exchange account. Before preparing a new mainnet
validation campaign, obtain the numeric Binance Spot account UID from
an independently trusted account record. Keep the record private.

Prepare the domain-separated commitment without placing the UID in
command-line arguments or shell history:

```sh
apexes-promotion-account --network mainnet < /trusted/account-uid.txt
```

The input is a canonical positive decimal u64, optionally followed by a
single line ending. The output is the lowercase SHA-256 of the UTF-8
bytes "apexes/binance/spot-account/v1", a newline, the exact network
label, a newline, the canonical UID, and a final newline. The helper
also accepts an independently retained --expected-sha256 pin. It never
queries the exchange or authenticates the input UID. The digest is a
stable account identifier, not an anonymization mechanism; protect it
along with the account evidence. Do not derive the expected pin from
the candidate runtime response.

Place the digest in the existing promotion object's
exchange_account_sha256 field before exporting the canonical
configuration. The launcher exposes the same field. The supervisor
and approval/activation ingress refuse mainnet selections without
this pin. The canonical release configuration binds it in the account
scope alongside the catalog revision receipt. Changing only the pin
changes the configuration artifact and invalidates its prior validation
binding.

At launch the engine checks the signed Spot account response before
opening the user stream or opening the managed inventory store.
Both subsequent typed wallet observations in the promoted inventory
handoff must independently contain the same selected numeric UID.
Missing, null, duplicate, noninteger, zero or mismatched UIDs refuse
the startup. A correct UID cannot substitute for a valid wallet
observation. The bound reader uses the exact selected network, TLS,
a bounded response, no redirects or proxy, and no general retries
(the explicit timestamp-rejection retry remains). It shares the
runtime rate-limit and clock state, and allows only the signed account
GET and the same-family clock. The normal unbound wallet reader is
unchanged. No raw UID is emitted by this check.

This intentionally changes new mainnet admission: earlier approved
configurations lacking the UID commitment remain readable for audit,
but require a new accepted account-bound validation artifact and
authorized promotion to start or roll back under the new engine.
Use a new strategy version when a previous promotion version cannot
be reapproved. Unscoped Testnet remains compatible; a supplied
Testnet commitment is checked against the Testnet account.

This verifies the selected account returned by the authenticated API
at startup, not a transferable exchange signature, external account
ownership, every future request, API-key rotation safety, or actual
mainnet rollback qualification. The existing inventory owner and
runtime lease requirements are unchanged.

### Exclusive account-scoped runtime lease

For releases with an exchange account commitment, the verified release
also retains the commitment extracted from the exact accepted canonical
configuration artifact. The engine independently checks that it equals
its selected launch pin. The runtime promotion lease then holds two
session-level advisory locks on the same detached PostgreSQL connection:
the existing strategy lock and an additional account lock.

The account key is derived from SHA-256 over the domain-separated
"apexes/promotion/exchange-account-lock/v1" label, newline and the
selected commitment, using the first eight digest bytes in the
two-integer advisory-lock namespace. It does not include the strategy
name, catalog UUID, configuration revision or schema. Consequently two
account-bound sessions in different strategy streams or schemas of the
same PostgreSQL database contend even when their local catalog records
differ. Independent account commitments can hold leases concurrently.
The account acquisition is nonblocking once the active strategy has
been verified; a busy account refuses startup and closes the detached
connection. The journal still serializes approval and activation by
strategy, not by account.

Every existing runtime lease probe now checks both required locks on
the original backend and in the original database, in their exact
advisory namespaces. A missing account lock is as fatal as a missing
strategy lock, even if the other remains held. The existing irreversible
lease-loss latch and managed dispatch gate apply. Explicit release
attempts both unlocks and closes the detached session even when an
unlock fails. No lock returns to a connection pool.

All account-bound engine sessions using a given exchange account must
use the same PostgreSQL database for this exclusion to be effective.
Different databases, different clusters, unbound legacy/testnet
sessions, independent API clients and other external traders do not
participate. Hash collisions may conservatively refuse unrelated
accounts. This remains a cooperative database-local fencing mechanism,
not exchange-side atomic fencing or proof of actual rollback, and
in-flight requests can outlive detection of a lost lease. Existing
unbound releases retain strategy-only lease behavior where allowed;
mainnet admission continues to require a commitment.

### Durable EMS quiescence before promoted handoff

Empty local and venue open-order lists alone are insufficient for an
ordinary promoted restart or rollback. A previous engine might have
reserved an EMS parent budget, committed only one side of a child
dispatch, or left a scheduler intent without any working exchange
order. The promoted Spot handoff now additionally checks the durable
OMS and EMS journal both before and after each remote order readback.

The check is a bounded, non-mutating database transaction on the
original bound inventory backend. It checks the exact schema-local
advisory lock and persisted owner and uses the existing checkpoint
journal lock order, including a shared EMS schema initialization
guard. Contention, incomplete schema and missing permissions refuse
qualification; the transaction never attempts to repair records.

It requires:

- terminal, non-uncertain OMS orders without reservation breaches;
- released parent allocations, with exact consumed totals matching
  every settled child and the authoritative local fill/commission rows;
- terminal EMS parent records with no pending dispatch flag, ID or
  quantity, and matching parent allocation identity and submitted amount;
- complete bidirectional parent/child/dispatch links, contiguous child
  sequence numbers, and consistent symbol, venue and side.

A genuinely fresh direct-only database without EMS tables is allowed
only when its OMS journal contains no parent allocations or EMS links.
Previously released but orphaned allocations, legacy child links
without dispatch IDs, or ambiguous/overrun settlement evidence require
audited reconciliation before promotion. There is no automatic release,
cancel, rescheduling or fallback. Non-promoted startup and the ordinary
shutdown readback API are unchanged.

These are local locked predicates and separate exchange observations,
not an atomic transaction with the venue. They do not establish actual
mainnet rollback, source authenticity or continued exchange exclusivity.

### Exact owned-quantity recovery

The promoted inventory reconstruction requires explicit wallet rows for
every selected base and quote, even for a flat predecessor. Durable
fill IDs must be unique, their supplied execution timestamps must be
nondecreasing and cannot postdate the first selected wallet receipt.
Equal timestamps retain the durable source ordering (including the OMS
exchange-trade-ID tie breaker); the recovery function does not reorder
or infer causality. Nonzero commission requires an explicit canonical
asset identifier, and a fee in a different owned base remains
unsupported. This is not a fee valuation or account cash-flow audit.

Both ordinary and promoted recovery use checked exact decimal arithmetic
for the owned base quantity and the raw fill gross cost. An
unrepresentable net receipt, base commission, sale debit, accumulated
quantity, or gross cost refuses startup rather than silently rounding
or panicking. The weighted average of prior rounded entry cost remains
the existing local ledger convention (checked multiplication, addition
and division); overflow, zero/erased positive cost components, and an
unrepresentable average refuse recovery. A flat position clears its
basis, and a subsequent purchase establishes a new one. This does not
claim exact realized P&L, quote or third-asset fee valuation, or the
exchange's cost basis.

Legacy unpromoted sparse wallet handling remains unchanged; the promoted
path never treats missing rows as zero. Refusal latches the existing
handoff gate before the second wallet request or any trading admission.
These checks are local arithmetic and selected-source predicates, not
production rollback qualification or exchange-side fencing.

### Locked promoted journal witness

The promoted inventory baseline now derives fills, delivery sequence
maxima and the absence of parent allocations from one transaction on
the original inventory-bound PostgreSQL session. The same locked
journal quiescence predicates apply at initialization and final
verification. In addition to the OMS/EMS relations, the persisted
inventory owner relation is protected against concurrent writers, and
each selected relation must be an ordinary table in the bound schema.
The original granted advisory lock and owner are checked before and
after the read. Refusal explicitly rolls back the read transaction.

The in-memory witness uses domain-separated SHA-256 commitments of the
full database rows (UTC timestamp rendering, stable primary-key order),
including fill exchange trade identifiers and delivery sequences,
terminal orders, allocations, and optional EMS parent and child rows.
An absent EMS schema differs from a present empty one. Equal projected
fills and sequence maxima cannot hide a changed historical terminal
row, a changed trade identifier or a changed settled parent budget.
A changed witness refuses the handoff instead of reseeding delivery
progress. This witness is process-local, not a portable signed receipt.

The bounded snapshot refuses more than 100,000 combined journal rows
or a read exceeding five seconds, rather than truncating recovery.
Malformed order/fill relationships, invalid amounts, nonfinite values,
nonpositive delivery sequence values, and fill decimals that cannot
be represented exactly in the native Decimal model also refuse.
The ordinary unpromoted recovery path keeps its existing baseline
semantics. Promotion verification requires an actual promoted
witness, unchanged initial delivery progress, and no staged or failed
callbacks.

This detects differences between the two locked local observations.
It does not prove that there was no transient mutation between them,
the venue's history is complete, or a successor is safe to start
without independent reconciliation of the stopped predecessor.

## Live Spot Testnet Promotion, Rollback & Reconciliation Qualification

The full promotion lifecycle was exercised end-to-end against live Binance Spot Testnet (`wss://testnet.binance.vision`, `https://testnet.binance.vision`), ClickHouse `VersionStore`, local `ResearchStore`, and least-privilege PostgreSQL (`apexes_runtime`, `APEXES_POSTGRES_RUNTIME_ROLE_REQUIRED=1`):

1. **Dual-Version Validation & Registration**: Walk-forward `ValidationPlan::run` produced accepted `ValidationReceipt`s for `spot_drill_264` `v1` and `v2`, bound to the release `apexes-engine` binary SHA-256 and canonical `LaunchConfig::promotion_configuration_bytes()`, and `VerifiedRelease::load` succeeded for both.
2. **Forward Promotion (`v1` -> `v2`)**: Disjoint authenticated operators (`alice` approver, `bob` activator) drove `apexes-promotion-control` (`GET /promotion/selection`, `POST /promotion/approve`, `POST /promotion/activate`) through `v1` and `v2`. Each `apexes-engine` launch acquired its `PromotionLease`, completed `recover_promoted_spot` (`promoted startup: verified bounded inventory handoff`) against live Spot Testnet `/api/v3/account` and `PostgresEms`, connected to `apexes-market-data-gateway`, and reached `live session health: Running`.
3. **Live Rollback (`v2` -> `v1`) & Refusal Check**: Operators approved and activated `action: "rollback"` (`v2 -> v1`, journal sequences 1–6). Re-launching `v2` was refused (`exit_code=1`), while re-launching `v1` re-acquired `PromotionLease`, completed `recover_promoted_spot`, and reached `live session health: Running`.
4. **Live Exchange Compatibility Fix**: Live Spot Testnet qualification uncovered that `/api/v3/account` includes non-ASCII asset symbols (such as `这是测试币`, `币安人生`, `牛来`). `SpotWalletSnapshot::new` in `crates/apexes-core/src/spot_wallet.rs` was updated to accept valid non-ASCII asset identifiers while continuing to reject ASCII lowercase, whitespace, control characters, empty names, and duplicates.
