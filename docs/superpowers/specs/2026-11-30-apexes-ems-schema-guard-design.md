# F04.05 cooperating EMS schema initialization guard

The shared execution-journal qualifier previously checked optional EMS
relations using to_regclass before locking existing tables. A cooperating
initialization in flight could leave both relations invisible and therefore
appear to be an empty history. An isolated PostgreSQL test reproduced
opening inspection success while an independent schema installation
transaction held the proposed advisory guard and created an uncommitted
parent relation.

Use a shared, schema-scoped advisory transaction guard in OMS before any
optional EMS relation lookup. Actual PostgresEms initialization obtains the
same guard exclusively before DDL and executes its complete migration in
one transaction. Both directions refuse immediately when the guard is
unavailable. Transaction completion releases the guard. Existing journal
relation locks and unsupported-history predicates remain in force. EMS
starts recovery/scheduling only after the migration commits. The guard is
separate from the owner lease and does not authorize startup.

The guarantee covers cooperating code using this lock namespace in the
same current_schema, not arbitrary external DDL, schema/search-path
reconfiguration or older programs that do not participate. Nor does it
prevent future legitimate execution after an inspection finishes.

## Verification

- Opening inspection regression: refuses in-flight uncommitted EMS DDL;
  succeeds after rollback, with zero durable claims.
- Actual EMS constructor regression: held shared guard refuses initialization
  before either table is created; release allows normal initialization.
- All nine EMS PostgreSQL integration tests, seven atomic live-trading
  tests and six opening tests passed locally (22 total).
- Strict all-target OMS, EMS and live-trading Clippy, format/diff checks passed.
- Further managed claim/publication schedules, migration failure rollback,
  hosted CI and independent review remain outstanding.

## Managed publication and migration rollback qualification

The opening fixture additionally exercises actual managed claim refusal,
zero durable claims and faulted health, then a fresh managed claim after
release. Detached prefix inspection refuses the guard without faulting
health and recovers its exact prior prefix after release. Ordinary terminal
publication refuses and faults health, preserving the original head and sole
claim. The independently selected executed periodic batch fixture verifies
atomic writer confirmed rollback, consumed local claim, no retry and exact
OriginalUnchanged reinspection after guard release.

The production EMS constructor is challenged with a preexisting child view
that fails the child ALTER after creating the parent table and index. The
failed migration leaves no parent relation or parent index, releases its
transaction guard, and permits normal initialization after removing the
fixture view. No production recovery repair or schema authority is added.

Local results: all ten EMS PostgreSQL tests, eight atomic tests and six
opening tests passed (24 total). Strict OMS/EMS/live-trading all-target
Clippy, formatting and diff checks passed. Detached outcome/verification
and schema-scope isolation remain next; hosted CI and independent review
are outstanding.

## Detached outcomes and independent schemas

The direct-callback boundary fixture now refuses both detached verification
and recovery snapshot inspection while an exclusive schema guard is held.
An independently bound schema qualifies its opening checkpoint concurrently;
release restores the original exact boundary, order/fill counts and sole claim.
The real transport-fault fixtures also refuse both acknowledged and original-
unchanged outcome inspection while the guard is held and requalify the exact
original outcome after release. The production EMS constructor successfully
initializes an independent schema while a shared guard prevents initialization
in the first schema. No collision-free guarantee for hashtext keys or arbitrary
search-path changes is implied. All ten EMS tests, eight atomic tests and the
direct-callback boundary regression passed locally, along with strict all-target
OMS/EMS/live Clippy, formatting and diff checks. Migration cancellation and
guard lifetime remain to be qualified; hosted CI and independent review remain
outstanding.

## Actual migration cancellation and guard lifetime

An independent transaction holds ACCESS EXCLUSIVE on the child table. The
production EMS constructor executes parent DDL and is observed through
pg_blocking_pids waiting on the child relation. The parent relation remains
invisible, and an independent shared advisory transaction guard refuses.
Dropping the constructor before the wait completes and releasing the blocker
permits the test to observe actual shared guard acquisition within a bounded
interval. No parent table or parent index survives, no child dispatch occurs,
and fresh initialization after removing the fixture child table succeeds.
This proves the tested pre-commit cancellation schedule, not arbitrary
post-COMMIT transport failures or external schema changes. All eleven EMS
PostgreSQL tests, eight atomic tests and six opening tests passed locally
(25 total); strict OMS/EMS/live all-target Clippy and format/diff checks
passed. Hosted CI and independent review remain required.

## Checkpoint-side guard lifetime review

The real managed atomic final-stop cancellation fixture now probes the
exclusive EMS migration guard from an independent transaction while the
actual batch INSERT is blocked on the test-only advisory lock. Exclusive
acquisition refuses, proving that the checkpoint transaction retains its
shared guard after journal qualification and through staging. Dropping the
runner and releasing the INSERT blocker permits bounded observation of
exclusive guard acquisition. The existing test then proves exact unchanged
head, retained intent, faulted health and no fallback. All eight atomic
PostgreSQL regressions passed; strict OMS/EMS/live all-target Clippy and
format/diff checks passed. This is implementation-side review and targeted
qualification, not independent sign-off. Arbitrary external DDL and
post-COMMIT migration transport uncertainty remain outside the guarantee.

## EMS migration COMMIT transport qualification

The test-only loopback PostgreSQL relay now selects the real EMS migration
transaction by its parent CREATE TABLE statement rather than unrelated
pooled transactions. Four schedules cover before-COMMIT disconnect, lost
successful COMMIT acknowledgement, and cancellation on either side of
COMMIT. Relay counters independently distinguish server commit from client
acknowledgement. After interruption, shared guard acquisition and exact
relation/index inspection distinguish complete rollback from committed
DDL; orders/fills remain empty and the original head/zero durable claims
are preserved. Fresh explicitly initialized manager and EMS instances
succeed for either outcome; no automatic retry or recovery authority is
added. This is scoped to isolated empty-history fixtures and the observed
wire schedules, not arbitrary DDL or live exchange qualification. The new
four-case regression, all eight atomic tests and eleven EMS PostgreSQL tests
passed (20 test functions); strict OMS/EMS/live all-target Clippy and
format/diff checks passed. Hosted CI and independent review remain required.

## Managed startup health admission

The real restored runner previously returned an EMS construction error after
consuming its startup claim without latching managed health. A new actual
wire-fault regression reproduced the missing fault. A scoped drop guard now
faults managed health on failed or cancelled EMS construction, disarming only
after successful construction. Unmanaged behavior is preserved through the
existing opt-in fault semantics. Four before/after COMMIT disconnect and
cancellation schedules verify no strategy callbacks, faulted submission gate
that cannot advance to readiness, exact original head and one durable claim.
Fresh managed startup refuses reuse of that claim. All eight atomic tests,
legacy startup regression and both migration transport regression functions
passed (11 distinct test functions), strict OMS/EMS/live all-target Clippy,
format and diff checks passed. Remaining cancellation windows outside EMS
construction and independent review are not qualified by this change.

## Remaining pre-readiness cancellation windows

The real runner could be dropped while awaiting the durable claim without
latching managed health. The observed PostgreSQL head-wait regression
reproduced this gap. A pre-readiness drop guard now covers strategy
preparation through subscription and the event loop, faulting initializing
or reconciling manager/config gates if execution fails or is abandoned.
The narrow EMS construction guard remains; successful runner completion
and already-running sessions are not reclassified as startup failures.
Three observed cancellation schedules cover the claim head-row wait,
a pending provider subscription, and a subscribed stream that supplies
no usable market event. All refuse readiness and callbacks, preserve the
original head, and retain zero claims before admission or one claim after
admission. Twelve focused integration tests, strict OMS/EMS/live all-target
Clippy, formatting and diff checks passed. Claim COMMIT transport faults,
subscription refusal, independent review and external evidence remain open.

## Startup claim transport and subscription refusal

The actual restored runner is challenged through the existing wire relay
selecting the startup claim INSERT. Five schedules cover disconnect before
COMMIT, lost successful acknowledgement, cancellation after INSERT, before
COMMIT, and after server COMMIT. Independent reopened opening inspection
and claim count distinguish rollback from a consumed claim; the original
head remains unchanged. Managed health latches, no strategy callbacks run,
and no readiness is granted. A fresh independently qualified startup
succeeds only after confirmed rollback; a durable claim always refuses
reuse. The actual provider subscription error after admission likewise
faults health and preserves the consumed claim and original head. No new
retry or recovery authority is introduced. All eight atomic, five startup
and one restore regression passed (14 distinct functions); strict
OMS/EMS/live all-target Clippy, formatting and diff checks passed.
Multi-instrument readiness, pre-readiness stop boundaries and independent
review remain to be qualified.

## Multi-instrument readiness and explicit early stop

The real restored runner uses a two-instrument checkpoint and controlled
market stream. A BNB trade exactly at the checkpoint boundary does not
qualify readiness; a fresh BTC trade leaves managed health Reconciling
and submissions blocked. Fresh BNB coverage advances to Running. Stopping
before the second fresh observation previously returned normally while
leaving the gate eligible for later startup_ready. The startup drop guard
now latches initializing/reconciling gates on every exit, including normal
early stop, while leaving already-running sessions unchanged. The test
checks both stop schedules, exact retained envelope, one durable claim
and absence of a new coherent boundary. Pre-readiness strategy callbacks
are not prohibited by this change; the existing submission gate remains
the authority. Fifteen focused integration functions and strict
OMS/EMS/live all-target Clippy, fmt and diff checks passed. Feed invalidation,
closure and mark-only readiness coverage remain to be qualified.

## Feed closure and pre-readiness admission

The actual managed runner previously hung on an ended provider because
MarketEventBus retained a strong broadcast sender. The observed bounded
closure regression reproduced this. The bus now retains only a weak sender;
the forwarding task owns the strong sender, so buffered events drain and
receivers observe closure when forwarding ends. Subsequent subscriptions
to the ended bus refuse with restart required, without automatic reconnect.
The managed restore fixture covers closure, fresh mark-only coverage, fresh
book invalidation and pre-boundary book invalidation. Mark-only evidence
does not qualify readiness; either invalidation latches health, and closure
terminates the runner with health latched. Exact original head and one
durable claim survive. The bus regression checks buffered event delivery,
closure and refusal of reuse. Thirteen message-bus and fifteen focused
live integration functions passed; strict bus/OMS/EMS/live all-target
Clippy, fmt and diff checks passed. Downstream compatibility, multi-venue
and lagged-feed qualification and independent review remain open.

## Lagged and multi-venue readiness; downstream compatibility

A one-slot actual market broadcast with a ready burst forces the restored
runner to observe a lag and latch the market-data-gap fault before readiness.
The original checkpoint and sole claim survive. A managed legacy two-venue
fixture uses the same symbol on Binance and OKX: one venue cannot satisfy
the other, both fresh feeds qualify readiness, and closing the other feed
before coverage faults the gate. This does not expand restored execution
authority beyond the existing Binance spot scope. The paper runner now has
a bounded finite-provider completion regression with the stop sender held
open; it drains observations and retains its expected trade. All 15 paper,
13 message-bus, four ingestion unit and eight startup integration tests
passed (40 functions), with strict all-target Clippy across affected crates
and fmt/diff checks. Actual durable ingestion flush and UI lifecycle
qualification remain open; the ingestion unit group alone is not proof of
storage durability.

## Downstream ingestion acknowledgement

The ordinary ingestion loop previously discarded a failed storage batch
and could report success on upstream closure or stop. The same production
loop now propagates any unacknowledged write as an error, clears each buffer
only on acknowledgement, and does not automatically retry an uncertain
write. A deterministic finite-provider fixture exercises the real loop
with a controlled writer and verifies both exact trade IDs are attempted
once, success on acknowledgement and refusal on injected failure. A real
ClickHouse regression uses a unique symbol and verifies exact independent
readback of the two trade IDs after upstream termination. It compiles but
was not executed because local ClickHouse was unavailable. Five ingestion
unit functions passed; strict market-data/bus/storage all-target Clippy
and format/diff checks passed. This change neither guarantees recovery of
unacknowledged buffers nor qualifies historical completeness or durable
ClickHouse readback. UI lifecycle and independent review remain open.

## UI feed lifecycle

The WebSocket server now establishes the bus subscription before upgrading.
A terminated bus returns HTTP 503 rather than a successful upgrade followed
by immediate disconnect. Upstream closure drains the forwarded stream and
sends a close frame; the server also observes idle peer closure. The client
observes explicit close frames, and output-receiver shutdown interrupts
connection attempts, idle reads and reconnect backoff, ending in Disconnected.
Real loopback server/client tests qualify trade delivery, closure/refusal
and idle-client cancellation; the message-bus suite remains compatible.
This is transport lifecycle qualification, not proof of executable market
freshness from a UI connection indicator. Actual ClickHouse readback and
independent recovery review remain open.

## Managed startup preflight refusal

A real restored-runner regression reproduced an unlatched gate on zero
reconciliation interval refusal before startup preparation. The existing
managed startup drop guard is now installed before configuration and
registry validation. Both shared and separate manager/config gates latch
on the observed preflight refusal; no callback, claim or head mutation
occurs, and readiness cannot subsequently be granted. Nine startup, eight
atomic and one multi-instrument PostgreSQL regression passed; strict
OMS/EMS/live all-target Clippy and formatting/diff checks passed. This
does not independently qualify all registry failures or scope binding.

## Restored OMS scope admission

A real restored-runner fixture reproduced admission of a changed configured
symbol against the manager's different bound scope. Before consuming the
claim, the runner now requires exact nonempty Binance Spot symbol/currency
coverage with no duplicates or unsupported instruments. Seven refusal cases
cover symbol, currency, venue, asset class, duplicate, empty configuration
and empty bound scope. No callbacks or claims occur, health latches and
the exact original checkpoint survives. Ten startup, eight atomic, one
multi-instrument and one successful restoration regression passed; strict
OMS/EMS/live all-target Clippy and fmt/diff checks passed. The check binds
the OMS execution projection to runner configuration, not the operator's
opaque StateIdentity scope or config fingerprint. Independent strategy
source and configuration evidence remains an explicit prerequisite.

## Explicit engine scoped Drift configuration binding

The existing scoped payload verifies source hash, venue/symbol keys and
initial parameters during restore, after the claim. An engine regression
showed the explicit loader accepted an unrelated validly shaped envelope
configuration digest before live startup. The scoped constructor now
computes SHA-256 over the JSON tuple (`apexes.scoped-drift-config.v1`,
existing ScopedConfig, full Instrument specifications sorted by venue and
symbol). ScopedConfig includes the exact script byte hash, ordered scope
and sorted initial parameter checkpoint. The fingerprint is frozen at
construction; runtime hot parameter updates do not change it. Both
independent engine instances must match the external receipt digest before
any live gateway/server startup. The regression refuses unrelated digests,
changed initial parameters, changed source bytes, changed instrument
metadata and changed coverage, while accepting an equivalent reordered
universe. Twelve engine binary tests and two scoped Drift integration
functions passed; strict engine/strategy all-target Clippy and fmt/diff
checks passed.

For newly qualified captures, obtain `DriftScriptStrategy::scoped_config_sha256()`
from the independently qualified original constructor and use that exact
value in `StateIdentity.config_sha256` before publishing the envelope and
retaining its acknowledged receipt. Explicit engine recovery rejects old
opaque digests; do not edit a receipt or recalculate a digest to bless an
old checkpoint. No automatic migration or fallback is provided. Legacy
loading, generic checkpoint APIs and payload format remain unchanged.
This is a scoped strategy fingerprint, not proof of interpreter dependency
versions, whole-engine configuration, network/account identity, external
source provenance or qualified warm-up. Generic programmatic admission
and capture-side production qualification remain open.

## Capture and programmatic admission fingerprint verification

The optional `Strategy::checkpoint_config_sha256` hook (forwarded through
boxed strategies) exposes an independently computed configuration identity.
Scoped Drift implements it using the frozen versioned digest. Generic
checkpoint capture and restore reject mismatches before payload operations;
strategies without the hook retain their existing external identity contract.
Both active and candidate fingerprints are checked before a live startup
claim; offline no-order warm-up checks configuration before callbacks and
retains its mismatch result. Real scoped Drift tests now use the constructor
digest at capture and reject an unrelated digest, while preserving exact
hot-parameter restart behavior. A PostgreSQL runner fixture checks each
instance independently, with zero claims/no callbacks/exact unchanged head
on refusal and successful fresh matching admission. Twelve engine binary,
two scoped Drift, two offline warm-up, eleven startup and thirteen checkpoint
test functions passed (40 distinct functions); strict strategy/engine/live
all-target Clippy, formatting and diff checks passed. This is not proof
of trusted source provenance, qualified historical completeness or full
configuration identity for strategies without the optional hook. Existing
scoped Drift checkpoints with unrelated digests must not be rewritten or
automatically migrated. Independent review and external evidence remain open.

## Independently retained source pin

`RecoverySelection::new_source_pinned` creates a version-2 receipt with
a lowercase SHA-256 source digest. Retain the original qualified
constructor's `scoped_source_sha256()` and `scoped_config_sha256()`
with the acknowledged checkpoint and original overrides. Do not compute
a replacement source pin from a candidate during recovery. Version-1
generic receipts retain canonical encoding and existing generic behavior;
the explicit engine Drift loader now refuses them. The verified scoped
constructor hashes the same bytes it parses before any parsing or
interpreter evaluation, and the engine verifies the configuration digest
of both independently constructed instances. Programmatic version-2
startup checks both source identities before claim, including missing
identity refusal; pinned offline warm-up verifies the source before
construction. Tests cover unpinned and wrong-source loader refusal
(including changed invalid syntax), canonical receipt version/digest
validation, exact retained checkpoint and zero claims on programmatic
refusal, fresh matching admission and pinned warm-up. Twelve engine,
three receipt, twelve startup, two scoped Drift and two offline warm-up
functions passed (31 total); strict strategy/engine/live all-target
Clippy, fmt and diff checks passed. The trusted origin and retention of
the receipt, dependencies/interpreter qualification, launch/account
identity and source completeness remain operator/external prerequisites.
No automatic receipt migration, signing or trust establishment is implied.

## Prepared source-pinned capture and retention

The bounded library workflow prepares the exact envelope and version-2
selection before publication, requiring both locally declared digests.
The expected receipt is not acknowledgement. Retention requires the exact
returned acknowledgement and uses the existing create-new durable file
writer. A real PostgreSQL test checks missing/mismatched identity refusal,
wrong acknowledgement without a file, successful CAS publication, file
retention failure with acknowledged database head intact, explicit retry
of file retention with the same acknowledgement, overwrite refusal,
reopen and managed restore (first callback value 43, sole durable claim).
The real scoped Drift warm-up fixture also compares prepared envelope
bytes and expected receipt to the existing capture. Fifteen focused test
functions and strict live all-target Clippy, fmt/diff passed. The caller
must independently qualify original overrides, owner, boundary and actual
publication acknowledgement; this is not atomic DB/file commit, proof of
source authenticity, or permission to retry an uncertain publication.

## Resolved inventory owner preflight

The engine now derives the existing Binance Spot owner encoding from the
resolved gateway, launch strategy reference and configured instruments
before opening the user-data stream, binding the database or registering
live execution components. Restored startup compares SHA-256 of that
encoding against the independently selected owner; refusal faults managed
health. The durable claim retains its separate bound-owner check. Engine
fixtures qualify exact matching owner, wrong network, changed credential
fingerprint, changed strategy reference and currency scope, and equivalent
reordered instruments without live exchange I/O. Twelve engine, three
receipt and one retained-capture PostgreSQL tests passed; strict engine/
live all-target Clippy, fmt/diff checks passed. This checks local owner
identity, not proof of remote account identity, whole launch/risk config
or exchange reconciliation; actual preflight side-effect refusal and
external evidence remain open.

## Actual engine preflight refusal

The live-mode entry accepts a credential lookup function; production still
uses the environment lookup. Missing credentials now fault managed health
in the same preflight as owner refusal. The engine regression enters the
actual live-mode function with injected fixture credentials, a deliberately
unusable database URL and an independently selected source-pinned receipt.
Both missing credentials and mismatched owner return the expected typed
error within a bounded timeout, leave health latched after attempted
readiness, leave risk/gateway/bus registrations empty and never write the
readiness marker. This is a local refusal-path qualification, not an
exchange packet trace or remote account proof. All 12 engine binary and
48 engine library tests passed; strict engine/live all-target Clippy and
format/diff checks passed. Remaining launch/risk identity, independent
review and external evidence stay open.

## Independent live launch policy pin

Version-3 recovery selections retain a source hash and independently
selected live policy digest. `LaunchConfig::live_recovery_policy_sha256`
uses the versioned domain `apexes.live-recovery-policy.v1`, network,
required risk limits, auto-derisk, exact reconciliation duration, effective
stale timeout (default 30 seconds), sorted margin tiers, market-condition
configuration, risk-free return and live observation policy. It excludes
credentials, URLs, ephemeral session identifiers and account state. The
explicit engine verifies the digest before interpreter construction and
again at live preflight before execution registration. Older generic
receipts retain their encoding but are refused by explicit engine recovery.
Use the independently qualified original policy at capture with
`PreparedSourcePinnedCapture::prepare_launch_pinned`; do not bless an old
receipt by deriving a replacement pin at recovery. The PostgreSQL retention
fixture preserves and verifies the version-3 digest through publish/reopen.
Tests qualify changes in required limits, auto-derisk, reconciliation
interval and stale timeout, equivalent explicit default, and changed
policy in actual live-mode refusal. Twelve engine binary, 48 engine
library, four receipt and one retained-capture PostgreSQL test passed;
strict engine/live Clippy and format/diff checks passed. Programmatic
callers must independently verify the policy against their own actual
configuration; this does not bind arbitrary programmatic registrations,
endpoint/database identity, remote account state or risk-state replay.

## Programmatic launch policy admission

Version-3 restored startup requires an independently computed
`IndependentLaunchPolicy` digest registered in the runner registry. The
engine registers its actual launch configuration digest after preflight;
programmatic callers must compute their own policy evidence, not copy the
selected receipt value. Missing, ambiguous or mismatching evidence refuses
before the durable claim. The retained-capture PostgreSQL regression
qualifies absent and conflicting evidence, latched health, zero claims,
no callback, exact retained head and successful fresh matching recovery.
Version-1/2 receipt admission remains unchanged. One retained-capture,
twelve startup and twelve engine binary test functions passed, along
with strict engine/live all-target Clippy and fmt/diff checks. This is
explicit caller-supplied policy evidence, not attestation of arbitrary
registered risk checkers, runtime policy projection or endpoint/database
identity; those and independent external qualification remain open.

## Live runtime projection and bound database refusal

The engine no longer accepts duplicate live risk, timing, network,
credential reference and database parameters alongside LaunchConfig.
LiveModeParams holds only the runtime readiness marker and health gate;
the actual live entry derives its settings from the same immutable
LaunchConfig used for independent policy verification. The real engine
preflight regression continues to qualify credential/owner/policy refusal.
The retained-capture PostgreSQL fixture now also exercises the actual
runner with matching independent policy and a deliberately mismatching
EMS database URL. The existing bound-store database fingerprint refuses
before claim, with latched health, no callbacks, exact unchanged head
and successful fresh matching startup. Twelve engine binary tests and
one retained-capture integration function passed; strict engine/live
all-target Clippy and formatting/diff checks passed. This binds the EMS
configuration to the current bound store, not independently to the original
physical database or gateway. Independent non-secret endpoint evidence
remains open; no database credential or URL digest is added to the receipt.

## Non-secret configured routing identity

The launch policy fingerprint domain advances to
`apexes.live-recovery-policy.v2` before the version-3 receipt workflow
is merged. The bounded route projection includes PostgreSQL host, port,
user, database and sorted supported options (`sslmode`,
`options[search_path]`); passwords are excluded. Ambiguous query overrides,
unsupported options, duplicate keys, missing identifiers and socket-style
encoded hosts refuse explicit recovery. The market gateway route includes
WS/WSS scheme, host, effective port and `/market`; authentication-bearing,
query-bearing and other unsupported URLs refuse. These constraints apply
to explicit engine recovery, not legacy live loading. The real engine
regression verifies equivalent reordered options and refusal of changed
DB port, database, schema, gateway port and host query overrides, including
actual live entry refusal with empty execution registry and latched health.
Twelve engine binary, 48 engine library, four receipt and one retained
PostgreSQL integration function passed; strict engine/live Clippy and
fmt/diff passed. This binds configured routes only, not DNS, environment
defaults, server certificate, physical cluster/schema identity or live
source provenance. Existing v1 policy digests must not be rewritten to
qualify old captures. Independent connected-server evidence remains open.

## Connected database identity qualification

`OrderStore::inspect_connected_database` uses a bounded read-only query
to derive a domain-separated digest from actual database and schema names
and catalog OIDs, current role, effective search path, and observed server
address and port. No authentication secret or connection URL is retained.
`OrderStore::new_qualified` compares independently selected original
evidence before initialization, then verifies every newly opened pool
connection before handing it out. The existing constructor remains
unchanged for legacy callers. Actual isolated PostgreSQL schemas on the
same server produce distinct digests; a refused constructor leaves both
order and checkpoint tables absent in the other schema. Matching evidence
permits initialization and inventory binding. All seven PostgreSQL
checkpoint integration functions passed; strict OMS/live all-target
Clippy and fmt/diff passed. This is observed catalog/routing identity, not
cryptographic physical cluster attestation: clones, spoofed servers and
changes after connection qualification are not excluded. The opt-in API
is not yet wired into engine/EMS startup or retained recovery receipts.
Independent capture/retention and actual source qualification remain open.

## Connected database receipt and startup admission

Version-4 selections retain the independently observed original connected
database digest. The explicit engine requires version 4 and initializes
the qualified OMS store before execution registration or user-stream
opening, faulting managed health on refusal. Programmatic version-4
recovery checks the actual bound inventory lease before the startup claim.
The PostgreSQL retained-capture test refuses a separately observed other
schema with zero claims and unchanged head, then restores using matching
evidence. Five receipt, twelve engine binary, twelve startup and one
retained-capture test passed, with strict Clippy and fmt/diff checks.
Generic earlier receipt versions remain supported. EMS connection
qualification, independent source evidence and physical cluster
attestation remain outside this slice.

## EMS connected database admission

The restored runner forwards the original version-4 connected identity
to the EMS constructor. The constructor performs a bounded read-only
identity preflight before schema migration; every newly opened EMS pool
connection checks the same identity after applying the statement timeout.
Identity refusal faults managed health. Earlier receipt versions and legacy
callers retain the existing unpinned EMS behavior. The PostgreSQL regression
uses two independently created schemas and checks refusal before EMS DDL,
no child submissions, and successful matching initialization. Twelve EMS
integration, twelve startup and one retained-capture tests passed, with
strict OMS/EMS/live Clippy and format/diff checks. The EMS qualification
still follows the durable startup claim, so a later EMS refusal does not
refund that claim. Pool checks do not constitute physical server attestation
or qualification of all post-connection mutations. Actual market-source
identity and independent connection-change fault tests remain open.

## Market subscription source qualification

Each live runner bus receiver retains its registered venue and exact
subscribed symbol set until the event is validated. Wrong venue or unknown
symbol events engage the health gate and are discarded before the merged
stream, restored boundary filter, activity clock or strategy callbacks.
The real managed multi-venue legacy runner regression now covers correct
coverage, closure, an event labeled as the other venue arriving on the
Binance receiver, and an unsubscribed symbol. The expanded regression
failed before the fix and passed afterward. All twelve startup and one
retained-capture PostgreSQL test functions passed, with strict live
all-target Clippy and format/diff checks. This verifies local subscription
routing rather than exchange authentication or external source provenance.
Restored single-venue mismatch and connection-change fault qualification
remain separate follow-up work.

## Restored source mismatch and changed database identity evidence

The actual restored runner feed-fault matrix now includes a wrong venue,
wrong symbol, and a wrong venue at the retained observation boundary.
Each is rejected before callbacks and readiness, with health latched,
one startup claim consumed and exact original checkpoint preserved.
The connected database regression verifies identity on the same open
connection before and after changing its search path, then restores
the original path and confirms matching identity. Recreating an empty
isolated fixture schema under the same name and URL changes its catalog
identity; qualified initialization refuses before DDL. All eight OMS
checkpoint and twelve managed startup tests passed, with strict OMS/live
Clippy and fmt/diff checks. These tests do not establish continuous
monitoring of every pooled connection or physical server attestation.
Actual pool reconnection refusal and runtime health latching remain
follow-up qualification items.

## EMS pool reconnection and checkout qualification

The qualified EMS pool checks selected identity on reused connection
checkout as well as new connections. Identity refusal faults managed
health and refuses the connection. A real PostgreSQL test holds existing
connections, renames the isolated original schema, creates an empty
replacement under the same name, closes the held connections, and
requires the pool to refuse subsequent acquisition. Health remains
latched after attempted readiness; the replacement schema has neither
EMS table. One reconnect, twelve EMS integration, twelve startup and
one retained-capture test passed, with strict EMS/live Clippy and
format/diff checks. Reused-connection checkout fault injection and OMS
runtime pool enforcement remain to qualify; this is not continuous
attestation after acquisition or independent physical server evidence.

## OMS runtime identity and reused checkout qualification

The qualified OMS constructor accepts an optional managed health gate.
It checks independently selected identity on new and reused pool
connections, discards mismatched connections, and latches health. The
expected identity is retained for detached lease verification; the
explicit engine supplies the actual managed gate. Legacy constructors
remain unchanged. Real PostgreSQL regressions change an isolated
connection's search path and force checkout of the altered session in
EMS and OMS, confirming a matching replacement and latched health.
The OMS detached lease refuses an altered search path, leaving the
other schema untouched. Three pool/lease, eight OMS checkpoint and
twelve engine tests passed; strict OMS/EMS/engine Clippy and fmt/diff
passed. Checkout and lease verification do not continuously attest
already acquired connections; coherent transaction identity and
actual runner fault propagation remain follow-up qualification items.

## Checkpoint transaction connected identity

All ordinary and coherent checkpoint transactions use a common detached
lease transaction entry. Qualified stores verify independently selected
connected identity inside the transaction, before checkpoint or journal
access. Mismatch faults managed health and rolls back; atomic batch
entry refusal is not attempted publication. Unqualified stores retain
the original transaction semantics. A real PostgreSQL test initializes
two isolated schemas with the same owner, changes the qualified lease
search path, and verifies typed refusal of checkpoint load, legacy
admission and coherent boundary verification, with both schemas unchanged.
One identity test, eight checkpoint, twelve startup and eight atomic
integration tests passed, plus strict OMS/live Clippy and fmt/diff.
Identity changes during later lock waits and actual restored runner
fault propagation remain open; no continuous server attestation claimed.

## Checkpoint transaction exit qualification

Qualified ordinary and coherent transactions repeat connected identity
verification before successful publication or readback. Atomic writer
exit refusal rolls back, with unknown outcome if rollback fails. The
actual isolated PostgreSQL transaction-local search path regression
verifies successful entry, changed identity refusal at exit, rollback
and latched managed health even after original settings return. One exit
identity, eight OMS checkpoint and eight atomic integration tests passed;
strict OMS/live Clippy and format/diff passed. This qualifies entry and
exit checks, not continuous identity throughout a transaction. Concurrent
schema change during a lock wait and actual runner propagation remain
open; no physical server attestation is claimed.

## Restored runtime connection loss

The actual version-4 restored runner uses qualified OMS and EMS
connections through the isolated PostgreSQL test relay. After fresh
market data establishes Running and a strategy callback, dropping
the relay causes managed health to latch, prevents renewed readiness,
and permits a bounded stop. Direct readback confirms the single claim
and exact original checkpoint. One runtime loss, twelve startup and
one retained-capture test passed, with strict OMS/live Clippy and
fmt/diff checks. This qualifies connection loss propagation, not a
concurrent catalog identity change during a transaction lock wait.

## Effective database namespace qualification

The shared connected identity probe uses catalog-qualified functions,
types and equality operators. It refuses an allocated temporary
namespace and requires pg_catalog to be first in effective lookup
order. Valid v1 fingerprint encoding is unchanged. Real PostgreSQL
regression checks unsafe explicit catalog ordering, temporary namespace
refusal and fresh-connection identity compatibility. Nine checkpoint
integration and three identity tests passed, with strict OMS Clippy
and fmt/diff checks. This is a conservative qualification restriction,
not proof of physical server authenticity or continuous identity.
Concurrent identity change during a lock wait remains unqualified.
