# 10.4 — Versioned shadow canary policy

This opt-in canary workflow combines a local SQLite policy journal, offline
cohort assignment, authenticated health sampling (loopback fixtures or remote
mutual-TLS HTTPS) and a fenced local process supervisor. It is separate from strategy promotion authorization
(F07.01) and the production release dossier (F07.03). The supervisor starts,
stops and switches only isolated shadow workloads; it never changes the live
service, routes live orders or authorizes deployment. Every command reports
`deployment_authorized=false`.

## Release and health binding

Supply immutable genesis and candidate release JSON objects with exactly
commit (40 lowercase hex digits), artifact_sha256 and config_sha256
(64 lowercase hex digits each). The release ID is SHA-256 of the sorted
compact JSON bytes. The convenience `stage` CLI additionally requires an immutable artifact
root and verifies both `artifact` and `config` bytes in the release-ID
directory before it mutates the policy journal. The artifact is streamed
with a 1 GiB limit and config with a 4 MiB limit; no symlinks, hard links or
special files are accepted. The hashes bind bytes, not signatures or release
provenance. The lower-level journal API remains a policy primitive and does
not inspect artifact files.

A stage command records the candidate and deterministic shadow cohort
threshold (1–1000 basis points). The cohort helper hashes the exact
release identity and stable workload ID into 10,000 buckets. This is
a deterministic selection rule, not a hard cap on actual workload
volume, and never selects real-money orders. Use only isolated shadow
workloads.

A promote command binds the current generation and exact candidate
release ID to a complete observation window: 30–600 seconds beginning
no earlier than staging, ending within 60 seconds of review, at least
100 samples, at most 1% errors, p99 at most 1000 ms, fresh feed,
reconciled state and shadow-only evidence. The independent reviewer
label must differ from the actor. Unknown, stale, invalid or failing
evidence refuses promotion. These are synthetic conservative defaults,
not deployment-specific SLOs. The caller must collect trustworthy
evidence, authenticate both actors and retain the original measurements;
this module does not prove the health claims.

## Authenticated remote health transport

`scripts/canary_health.py` keeps plain HTTP restricted to an explicit loopback
fixture. A non-loopback deployment health endpoint must use HTTPS with mutual
TLS; there is no remote bearer-only HTTP mode. The collector verifies the
server certificate against only the supplied PEM CA bundle, checks the
certificate hostname against the URL, requires TLS 1.2 or newer, and presents
the supplied client certificate. The exact CA bundle bytes must match the
operator-supplied `--ca-sha256` pin. System-wide CA roots and environment
proxies are not used, and redirects are refused so the bearer token is never
forwarded to another endpoint.

The CA bundle, client certificate and client private key must each be an
owner-owned, singly linked regular file with mode `0600` or stricter. Symlinks,
hard links, special files, oversized inputs, observed file/parent replacement
and a CA digest mismatch are refused. The private key is loaded through a
private temporary directory and the temporary key file is removed immediately
after the TLS context has loaded it. The existing bearer token remains
required and uses the same private-file checks as loopback collection.

Example remote collection (the CA pin is over the exact PEM bundle bytes):

```sh
HEALTH_CA_SHA256=$(shasum -a 256 /private/health-ca.pem | cut -d ' ' -f 1)
python3 scripts/canary_health.py \
  --database /private/canary.db --genesis-release /private/genesis.json \
  --candidate-release /private/candidate.json --generation 2 \
  --url https://engine.example.net:9443/canary/healthz \
  --token-file /private/health-token \
  --ca-file /private/health-ca.pem --ca-sha256 "$HEALTH_CA_SHA256" \
  --client-cert-file /private/health-client.pem \
  --client-key-file /private/health-client-key.pem \
  --duration 30 --confirm-shadow-only
```

New receipts include the transport scheme, canonical server hostname and port;
mutual-TLS receipts additionally bind the CA-bundle and client-certificate
SHA-256 digests and TLS minimum version. The exact health receipt is included
in the independent actor/reviewer approval statement, so changing the trust
identity after signing invalidates the command. Legacy health receipts without
transport metadata remain readable for existing local policy history, but the
independent approval coordinator refuses them for a new promotion; new
collector output always includes transport metadata. The Ed25519 registry still represents
explicit operator key identities; this does not integrate an enterprise SSO or
OIDC identity provider, and it does not authorize live deployment.

## Transaction and rollback

Use a trusted local coordinator and private directory. SQLite
BEGIN IMMEDIATE serializes updates and reads are transactional. Every
accepted transition advances a generation; commands compare it exactly.
The journal retains canonical commands, evaluation times and resulting
states and replays them on each operation, bounded to 10,000 entries.
An exact operation ID retry returns both the historical decision and
current state; a changed retry is refused. The genesis selection must
match on restart. No rejected command changes the head. Do not interpret
this as a tamper-proof log; administrators can rewrite or restore a
coherently altered history. Independently retain accepted receipts.

Initialize a new journal explicitly with `init`, then inspect the policy.
`inspect` opens an existing journal read-only; every mutation command requires
an existing journal and validates the genesis inside its write transaction.
Neither implicitly creates a missing journal. Never initialize a replacement
for a lost journal without independently reconciling the retained history.

The typed `stage`, `promote` and `rollback` commands derive the current
journal generation and perform the transition in one `BEGIN IMMEDIATE`
transaction. All three require `--artifact-root`. `stage` verifies the candidate
release before entering the transaction and again on both sides of the journal
insert. `promote` verifies the exact candidate selected as the new stable
release twice inside the transaction. `rollback` verifies the exact stable
release selected by the rollback transition twice inside the transaction,
including the previous release's executable and configuration bytes. Root,
parent, release-directory and leaf identities are pinned; symlinks, hard links,
changed files and replaced directories are refused without advancing the
journal generation. Each typed CLI transition stores the verifier result in
its journal command as `artifact_verification`: the exact release identity,
executable byte count/SHA-256 and configuration byte count/SHA-256. Journal
replay validates that receipt against the release selected by that transition,
so a later inspection can distinguish a receipt-backed selection from a legacy
policy event. Legacy events without this field remain replayable but are not
retroactively treated as artifact-verified. The low-level `apply` command
cannot inject or forge this coordinator-generated field. The receipt is a
compact JSON object containing `release_id`, `artifact: {bytes, sha256}` and
`config: {bytes, sha256}`; replay verifies its exact schema and binding to the
selected release. A stored command contains a receipt of this form:

```json
{
  "artifact_verification": {
    "release_id": "<sha256 of the canonical release identity>",
    "artifact": {"bytes": 12345678, "sha256": "<pinned executable digest>"},
    "config": {"bytes": 4096, "sha256": "<pinned configuration digest>"}
  }
}
```

The placeholders above are descriptive, not accepted values. It is not a
signature, provenance attestation or proof of a live process switch.

An exact operation retry returns the stored artifact receipt as historical
evidence without re-hashing current files. A new promotion or rollback always
performs a fresh check. The receipt does not prove that a live process was
switched, restarted or fenced; deployment authorization remains false.

The operation ID is an idempotency key: an exact intent retry returns its
original decision and the current head even after later changes; reusing the ID
for a different actor, reviewer or intent is refused. `rollback` selects the
currently staged stable release when aborting a canary, or the exact immediately
previous release after promotion. This removes the need to hand-author a target
digest or generation for a normal rollback. A historical retry remains an
idempotency response, not a fresh artifact check or deployment authorization.
The lower-level `apply` command remains available for exact pre-authored local
policy commands and does not provide deployment authorization.

```sh
python3 scripts/canary_release.py --database /private/canary.db --genesis-release /private/genesis.json init
python3 scripts/canary_release.py --database /private/canary.db --genesis-release /private/genesis.json inspect
python3 scripts/canary_release.py --database /private/canary.db --genesis-release /private/genesis.json stage --operation stage-42 --actor operator-a --release /private/candidate.json --artifact-root /private/releases --basis-points 100
python3 scripts/canary_release.py --database /private/canary.db --genesis-release /private/genesis.json promote --operation promote-43 --actor operator-a --reviewer operator-b --health /private/health-receipt.json --artifact-root /private/releases
python3 scripts/canary_release.py --database /private/canary.db --genesis-release /private/genesis.json rollback --operation rollback-44 --actor operator-a --reviewer operator-b --artifact-root /private/releases
```

Example rollback command (replace the target digests and generation with
the exact independently reviewed values):

```json
{"kind":"rollback","generation":2,"actor":"operator-a","reviewer":"operator-b","target":{"commit":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","artifact_sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","config_sha256":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}}
```

A rollback during a canary discards the candidate and preserves stable.
After promotion it selects exactly the immediately previous release and
clears the rollback slot; no arbitrary target or repeated toggle. Actor and
reviewer strings are independent labels, not authenticated identities. The
command is a policy selection, not an executable rollback of a live engine.
Actual deployment still needs authenticated approval, a deployment
supervisor, atomic binary/config switching, shutdown and reconciliation,
and independently qualified execution fencing. Do not infer authorization
from a successful retry.

## Atomic independent approval for shadow policy transitions

`scripts/canary_approval.py` can verify two independent Ed25519 signatures, but
its standalone verification result is observation-only. It does not authorize a
later journal write. For an approval-gated policy change, use
`scripts/canary_authorized_release.py`: it reconstructs the exact current
promotion or rollback intent, checks that it is byte-for-byte the command in
the signed statement, verifies the actor and reviewer signatures against the
pinned registry, and repeats that verification immediately before the SQLite
transaction commits. The selected executable and configuration are also
verified before commit. A stale generation, changed command, expired approval,
invalid signature, artifact mutation or changed receipt refuses the transition
without advancing the policy generation.

The read-only `approval-command` subcommand emits the exact command for the
current policy state. Extract its `command` member as the input to the existing
`canary_approval.py prepare` workflow; the operation ID used to prepare the
statement must be the same ID used by the final authorized transition. Sign the
actor and reviewer messages independently using their distinct role domains,
then pass the statement, pinned registry, public keys and signatures to the
coordinator. Keep every input, key and signature in a private directory; never
put private keys in the registry or journal. This is the intended operator path
when independent approval is required; plain `canary_release.py promote` and
`rollback` remain unauthenticated local policy primitives and must not be used
as substitutes for this gate.

Example promotion flow (the signing steps are intentionally performed by the
separate actor and reviewer):

```sh
python3 scripts/canary_authorized_release.py \
  --database /private/canary.db --genesis-release /private/genesis.json \
  --artifact-root /private/releases approval-command --kind promote \
  --actor operator-a --reviewer operator-b --health /private/health.json \
  > /private/approval-request.json
jq -c '.command' /private/approval-request.json > /private/approval-command.json
python3 scripts/canary_approval.py --registry /private/registry.json \
  --registry-sha256 "$REGISTRY_SHA256" prepare \
  --database /private/canary.db --genesis-release /private/genesis.json \
  --operation promote-43 --command /private/approval-command.json \
  --lifetime 60 > /private/statement.json
# Each signer obtains its role-specific message and signs it independently.
python3 scripts/canary_approval.py --registry /private/registry.json \
  --registry-sha256 "$REGISTRY_SHA256" message \
  --statement /private/statement.json --role actor > /private/actor.message
python3 scripts/canary_approval.py --registry /private/registry.json \
  --registry-sha256 "$REGISTRY_SHA256" message \
  --statement /private/statement.json --role reviewer > /private/reviewer.message
# The signatures are supplied after independent offline signing.
python3 scripts/canary_authorized_release.py \
  --database /private/canary.db --genesis-release /private/genesis.json \
  --artifact-root /private/releases promote --operation promote-43 \
  --actor operator-a --reviewer operator-b --health /private/health.json \
  --registry /private/registry.json --registry-sha256 "$REGISTRY_SHA256" \
  --statement /private/statement.json \
  --actor-key /private/actor.pub --actor-signature /private/actor.sig \
  --reviewer-key /private/reviewer.pub --reviewer-signature /private/reviewer.sig
```

For rollback, use `approval-command --kind rollback`, prepare a statement with
the same operation ID intended for the final `rollback` invocation, and omit
`--health` from both rollback commands. The coordinator derives and signs the
exact rollback target from the locked policy state; callers cannot substitute
an arbitrary target. Exact operation retries return the original approval and
artifact receipts as historical evidence without re-verifying or changing the
journal. The stored approval receipt binds the operation, policy generation,
statement and decision digests, registry digest, review time and distinct signer
key/signature digests. Journal replay validates its schema, policy binding and
non-authorization claims. The journal is still a local SQLite policy record,
not a tamper-proof audit store; retain the signed statement and source
signatures separately for independent verification.

This coordinator remains shadow-policy-only. It always reports
`deployment_authorized=false`; neither a valid signature nor a committed policy
transition switches a live process, routes live cohorts or authorizes trading.

## Qualification

```sh
python3 -m unittest discover -s scripts -p test_canary_release.py -v
```

The policy tests cover deterministic cohort selection, concurrent
generation races, stale/wrong/failed health, exact rollback, restart,
idempotency (including rollback retries after later state changes),
artifact-byte verification before staging, promotion and rollback, missing or
changed-target refusal without journal mutation, root/parent/leaf replacement
and hard-link refusal, journaled artifact-verification receipt replay,
forged-receipt refusal, tampered retained state, explicit journal initialization,
read-only inspection and malformed input refusal. Policy documents must be
singly linked regular UTF-8 JSON objects, 1–8192 bytes, with no duplicate
fields or nonfinite constants. Leaf reads reject symlinks and special files
and check observed metadata changes. The database and all input ancestors
still require a trusted private local directory; this is not an atomic
filesystem snapshot or protection against journal replacement.
CI runs them without production credentials.

Signed, replayable journal snapshots are available through
`scripts/canary_audit.py`; `scripts/canary_audit_s3.py` can now retain a
reviewer-signed snapshot in a versioned S3 Object Lock bucket. The archive
receipt is separate from the local snapshot and is issued only after the exact
object version has been read back and its COMPLIANCE retention metadata
verified.

Remaining scope: enforceable execution sandboxing, enterprise actor/reviewer
identity integration, safe live binary/config switching, production service
integration/restart and live rollback/reconciliation drills. Feature 10.4
remains In Progress until those live deployment and reconciliation gaps are
closed.

## Offline artifact verification (#449)

Use `scripts/canary_artifacts.py` to verify the actual bytes for every
selected stable, candidate and previous release against a read-only replay
of an existing journal. In a private immutable local artifact directory,
store each release as `<release-id>/artifact` and `<release-id>/config`,
where the directory name is the canonical release identity described above.
The verifier uses directory-relative opens, refuses symlinks at the root,
release directory and leaf file, and streams SHA-256 with nonempty size
limits of 1 GiB for the artifact and 4 MiB for the configuration.

```sh
python3 scripts/canary_artifacts.py --database /private/canary.db \
  --genesis-release /private/genesis.json --artifact-root /private/releases \
  --policy-state-sha256 "$EXPECTED_POLICY_STATE_SHA256"
python3 -m unittest discover -s scripts -p test_canary_artifacts.py -v
```

The expected policy state digest is now mandatory: select it from an
independently retained reviewed canonical policy state (sorted compact JSON),
not an unreviewed current journal. This is a CLI compatibility change.
Artifact and config leaves must be singly linked regular files. Descriptor
metadata and directory path identities are compared before and after reads
to refuse observed changes. This is not an atomic filesystem snapshot.

The deterministic receipt binds exact selected identities, file sizes,
digests and the policy generation/state hash. A second read refuses an
observed concurrent policy change. A missing or corrupt prior artifact
also refuses verification; no selected role is silently skipped. Protect
all ancestor directories and the database from untrusted writers; hashes
are not signatures. This is an offline observation, not a deployment
lock, and it does not prevent files or policy from changing afterwards.
It does not execute or switch binaries, establish health or authorize
trading/deployment. Authenticated provenance, atomic live switching,
reconciliation and fencing remain separate work.

## Offline workload assignment (#473)

Create an independently reviewed workload manifest with exactly these fields:
`schema_version` (1), `generation`, `policy_state_sha256` (from the selected
policy snapshot), `shadow_only` (true), and `workloads` (1–10,000 distinct
stable identifiers using the existing cohort identifier grammar). Retain the
exact manifest bytes and expected SHA-256 independently. Then run:

```sh
python3 scripts/canary_routing.py --database /private/canary.db \
  --genesis-release /private/genesis.json --manifest /private/workloads.json \
  --manifest-sha256 "$EXPECTED_MANIFEST_SHA256"
```

The read-only command refuses a missing journal, mismatched generation or
state digest, duplicate identifiers/JSON fields, unsafe manifest leaves,
and manifests over 1 MiB. It sorts the identifiers, assigns each exactly
one stable or candidate release using the existing cohort hash, and emits
counts, the manifest commitment and deterministic assignment digest. With
no candidate, all workloads select stable. A subsequent observed policy
change invalidates the receipt. The threshold is probabilistic over
workload identities, not a hard cap on this manifest or execution volume.

Keep all inputs and ancestors private and immutable during inspection.
The receipt contains workload identifiers; retain it privately. It does not
verify actual artifact bytes, authenticate workload eligibility, acquire
health evidence, execute or dispatch workloads, or lock the policy for later
use. Both execution_authorized and deployment_authorized are always false.
Use the separate artifact verifier for selected release bytes. Real shadow
execution, deployment fencing and live rollback remain unqualified.

```sh
python3 -m unittest discover -s scripts -p test_canary_routing.py -v
```

## Bounded journal schema verification (#547)

All journal reads and mutations verify the exact original two-table schema
and unique-operation autoindex, with no additional schema objects. Extra
indexes, views, triggers and tables are refused; this is intentionally a
narrow schema contract, not an arbitrary SQLite migration tool. Initialization
creates the schema only in an empty database. Existing journals must already
contain the exact independently selected canonical genesis. SQLite value/row
length is limited to 64 KiB (Python 3.11+), individual command and retained
state fields to 8192 UTF-8 bytes, and replay to 10,000 transitions. Duplicate
command keys and nontext fields are refused. Existing journal handles do not
recreate missing files. Keep the database and directory trusted: these checks
are not SQLite sandboxing, authenticity, or bounded disk I/O guarantees.

### Workload manifest identity checks (#560)

The offline assignment retains both the manifest descriptor and its parent
throughout the policy reads and assignment calculation. The exact selected
bytes must be UTF-8 JSON with integer numbers; observed file mutation,
replacement or parent identity changes cause refusal before receipt output.
Keep the manifest directory and ancestors trusted and immutable, including
unrelated entries in the immediate parent during the check. The database
must also remain trusted. These checks are not an atomic cross-file snapshot
or protection against later changes and do not authorize execution.

### Policy input identity and resource cleanup (#575)

Genesis and command JSON reads use a pinned immediate parent directory
and a bounded singly linked regular file. The opened and named identities
are compared before returning the parsed input; observed replacement or
parent changes refuse the read. Only UTF-8 JSON with integer numbers is
accepted. These checks do not hold the input descriptors across subsequent
journal transactions; use trusted immutable input directories and files.
SQLite journal connections are closed on successful and refused operations,
and regression fixtures explicitly close their own connections as well.
No execution or deployment authority is introduced.

### Review-wide artifact identity verification (#579)

The verifier compares opened and named leaf identities during hashing,
retains bounded identity records for the selected releases, and checks
those named directories and leaves again after the final read-only
policy snapshot. The root remains open through these checks. No second
full artifact hash pass is required. Observed late replacement or
mutation invalidates verification. The checks are sequential: callers
must keep the release store, its ancestors and inputs trusted and
immutable. This is not an atomic snapshot, a policy lock or deployment
authorization.

## Authenticated runtime health collection (#274)

The engine exposes `GET /canary/healthz` behind the same named bearer-token
middleware as `/session/ws` and `/metrics`. It records the authenticated
reader in the audit log and returns a small machine-readable readiness
observation. The endpoint is deliberately fail-closed: a session without a
managed health gate is not ready; readiness requires the managed phase to be
`Running` and the kill switch to be disengaged. The engine enters `Running`
only after startup recovery/reconciliation and its market-data freshness
watchdog remains part of that gate. The older public `/healthz` and `/readyz`
endpoints are unchanged.

Collect a complete observation window with:

```sh
python3 scripts/canary_health.py \
  --database /private/canary.db \
  --genesis-release /private/genesis.json \
  --candidate-release /private/candidate.json \
  --generation 1 \
  --url http://127.0.0.1:9101/canary/healthz \
  --token-file /private/canary-viewer.token \
  --duration 30 --interval 0.25 \
  --confirm-shadow-only > /private/health-receipt.json
```

The token file must be a singly linked regular file with mode `0600` or
stricter; the collector never prints the token. It samples at least 100 times
for a 30–600 second window, computes nearest-rank p99 request latency, counts
failed or non-ready observations as errors, and re-reads the policy journal
after sampling to reject a changed generation or candidate. Authentication
failures abort collection. The candidate and generation must match the
currently staged policy. The resulting JSON has the exact `health` receipt
shape accepted by `canary_release.py` and can be independently reviewed
before promotion.

`--confirm-shadow-only` is an explicit operator assertion, not a technical
proof that a workload is isolated. Run the collector only against an
isolated shadow deployment; never treat this receipt as evidence that live
orders are safe. The endpoint reports the engine's managed readiness and
freshness gate, not external exchange truth, workload routing, artifact
provenance or an independent reviewer identity. Preserve the original
receipt and separately authenticate the reviewer before promotion. This
collector does not start, stop, switch or restart a process, and does not
make deployment or execution authorization true.

```sh
python3 -m unittest discover -s scripts -p test_canary_health.py -v
cargo test --locked -p apexes-engine canary_health_endpoint -- --test-threads=1
```

### Operator command semantics

The typed command path is intentionally narrower than a general release
manager:

1. Retain the candidate binary and runtime configuration in a private,
   immutable directory named by the release identity. The release descriptor
   commits to both SHA-256 values and the source commit.
2. Run `stage` with a unique operation ID and a shadow-only cohort percentage.
   The CLI verifies the artifact and config before opening the policy write
   transaction, then verifies them twice more around the journal insert. A
   failed verification rolls back the SQLite transaction. Keep the artifact
   root and all ancestors private and immutable; this is not a filesystem
   snapshot or protection against a privileged concurrent writer.
3. Collect a complete health receipt using `scripts/canary_health.py` against
   the authenticated engine health endpoint. Preserve the original receipt
   bytes and the token file separately. The promotion command validates the
   release ID, generation, observation window, sample count, error budget,
   p99 bound, feed freshness, reconciliation and shadow-only flag.
4. Run `promote` with an actor and a different reviewer label and the same
   immutable artifact root. The CLI re-verifies the exact candidate executable
   and configuration, then stores their byte counts and SHA-256 values in the
   journal event. Labels are review metadata, not cryptographic identity, SSO
   or approval. A failed gate does not consume a generation.
5. If a canary must be aborted, `rollback` selects the stable release. If a
   promoted version must be reverted, it selects only the immediately previous
   release and verifies those exact executable/configuration bytes before
   committing. Retain the command result, byte receipt and journal generation
   as evidence; do not reuse operation IDs for a different action.

The CLI emits both the state resulting from the original decision and the
current journal head on an idempotent retry. This distinction matters when a
retry arrives after another operator action: a historical success is not a
claim that its release is still selected. Inspect the current state before
any subsequent action. The journal serializes cooperating local writers;
it does not authenticate them or provide distributed consensus.

No command here starts, stops, replaces or restarts an engine, changes a
service's binary/config symlink, moves real workloads, or authorizes exchange
orders. A production deployment supervisor must separately fence execution,
reconcile open orders and positions, verify the selected artifact at the point
of use, and qualify service restart and rollback under failure. Those remain
explicitly outside this increment.


## Signed external audit snapshots (#274)

The local SQLite policy journal is still a single-host coordination mechanism,
not an external durable audit log. `scripts/canary_audit.py` exports a
read-only, replay-verified snapshot with the exact genesis, ordered commands,
observation timestamps, resulting states, per-event SHA-256 digests and a
chained head digest. Database and evidence file reads refuse symlinks,
hard links, replaced paths and observed identity changes. Snapshot writes are
exclusive and do not overwrite an existing retained artifact.

```sh
python3 scripts/canary_audit.py export \
  --database /private/canary.db \
  --genesis-release /private/genesis.json \
  --captured-at "$AUDIT_EPOCH" \
  --output /private/audit-snapshot.json

python3 scripts/canary_audit.py signature-message \
  --snapshot /private/audit-snapshot.json \
  --snapshot-sha256 "$SNAPSHOT_SHA256" \
  --output /private/audit-signature-message.bin

openssl pkeyutl -sign -inkey /private/reviewer-ed25519-private.pem \
  -rawin -in /private/audit-signature-message.bin \
  -out /private/audit-snapshot.sig

python3 scripts/canary_audit.py verify \
  --snapshot /private/audit-snapshot.json \
  --snapshot-sha256 "$SNAPSHOT_SHA256" \
  --public-key /private/reviewer-ed25519-public.pem \
  --reviewer-key-sha256 "$REVIEWER_KEY_SHA256" \
  --signature /private/audit-snapshot.sig
```

The detached signature is domain-separated and binds the exact snapshot digest
and capture time. Preserve the snapshot, signature, public-key fingerprint,
source database identity receipt and independent capture context in an
external immutable/WORM store. The verifier checks the snapshot chain and
signature, not the remote store's object-lock mode, retention deadline, account
identity or replication status. Its result explicitly leaves
`external_durability_verified`, `deployment_authorized` and
`production_qualified` false. This is audit evidence, not a reviewer identity
provider or live rollback mechanism.

## Fenced local shadow-process supervision

`scripts/canary_supervisor.py` manages one foreground shadow process for the
selected `stable` or `candidate` policy role. Before launch it verifies the
release executable and configuration bytes against the policy digests, and
requires owner-controlled, non-group/world-writable release directories plus
a private owner-only work directory. The child receives the exact
`--shadow-only --orders-disabled` arguments and explicit
`APEXES_CANARY_SHADOW_ONLY=1`, `APEXES_ORDERS_DISABLED=1`,
`APEXES_LIVE_TRADING_DISABLED=1`, release ID and monotonic fencing generation
in its environment. Cohort-managed children also receive the validated
`APEXES_CANARY_WORKLOAD_ID` identity. The executable must remain in the foreground and honor
those shadow-only controls; flags and environment variables are not a sandbox
against a malicious or incorrectly built binary.

The supervisor serializes operators with a private advisory lock, writes a
canonical state record atomically with mode 0600, and records PID, process
start identity, process group, release ID and fencing generation. A one-byte
startup gate prevents the child from executing before the PID/fence record is
committed and the policy generation is rechecked. Stop signals only the
recorded process group after validating PID/start identity; it escalates only
while the group still has live members. `recover-stale` clears an obsolete
record without signalling a PID that may have been reused. `switch-shadow`
performs a stop/start role change while holding the same operator lock and
advances the fence.

Example (all paths are operator-managed private files/directories):

```sh
python3 scripts/canary_supervisor.py \
  --database /var/lib/apexes-canary/policy.db \
  --genesis-release /etc/apexes-canary/genesis.json \
  --artifact-root /var/lib/apexes-canary/releases \
  --state /var/lib/apexes-canary/supervisor.json \
  --lock /var/lib/apexes-canary/supervisor.lock \
  --workdir /var/lib/apexes-canary/shadow-work start-shadow --role candidate
```

Use `status`, `stop-shadow`, `recover-stale`, or `switch-shadow --role stable`
with the same global arguments. After a policy rollback, switching to `stable`
starts the exact stable release selected by the journal. This is a single-host
shadow-process lifecycle drill, not a live binary/config switch, production
service integration, authenticated reviewer identity, exchange/account
reconciliation or production rollback drill.


## Bounded shadow cohort execution (#274)

`scripts/canary_cohort_executor.py` connects the immutable offline workload
assignment to the fenced per-process supervisor. It accepts only the existing
`shadow_only=true` workload manifest and a current journal generation, and
starts at most 64 assigned workloads. Each workload gets its own private
state/lock directory, working directory, supervisor fencing generation and
`APEXES_CANARY_WORKLOAD_ID`. The process role and release digest must match the
exact deterministic assignment from `canary_routing.py`.

The executor pins the manifest identity for the complete startup, checks the
policy head before each launch and after the final launch, and rolls back all
started children if either input changes or any launch/receipt write fails. A
canonical private cohort receipt is atomically retained after every process
start, including role, release, PID/start identity, process group and fence.
The receipt permanently states `shadow_only=true`,
`deployment_authorized=false` and `execution_authorized=false`. The cohort
identity is unique; a stopped cohort is retained as evidence and is not
restarted in place. Use a new cohort ID for a later run.

Example (create the state/work roots as private owner-only directories and
supply the exact manifest digest produced by the offline routing review):

```sh
install -d -m 0700 /var/lib/apexes-canary/cohorts
install -d -m 0700 /var/lib/apexes-canary/work
python3 scripts/canary_cohort_executor.py \
  --state-root /var/lib/apexes-canary/cohorts \
  --cohort-id qualification-2026-12-07 start \
  --work-root /var/lib/apexes-canary/work \
  --database /var/lib/apexes-canary/policy.db \
  --genesis-release /etc/apexes-canary/genesis.json \
  --artifact-root /var/lib/apexes-canary/releases \
  --manifest /var/lib/apexes-canary/workload-manifest.json \
  --manifest-sha256 "$MANIFEST_SHA256"

python3 scripts/canary_cohort_executor.py \
  --state-root /var/lib/apexes-canary/cohorts \
  --cohort-id qualification-2026-12-07 status \
  --database /var/lib/apexes-canary/policy.db \
  --genesis-release /etc/apexes-canary/genesis.json

python3 scripts/canary_cohort_executor.py \
  --state-root /var/lib/apexes-canary/cohorts \
  --cohort-id qualification-2026-12-07 stop
```

`status` is healthy only when every recorded child still matches its process
identity and the current policy digest/generation. A stale policy marks the
cohort unhealthy but never silently reroutes or restarts a process. `stop`
uses only the retained supervisor state and lock files; it does not depend on
the working directories still existing. A missing state file, mismatched PID,
or live process group paired with a stopped state is **not** treated as proof
of successful shutdown; the receipt remains `partial-stop` for operator
reconciliation. The executor never accepts a live mode or order route and is
not a multi-host orchestrator, live binary/config switch, external durable
journal, exchange/account reconciliation or production rollback mechanism.

## External immutable audit retention (#274)

`scripts/canary_audit_s3.py` packages the exact canonical journal snapshot with
the reviewer Ed25519 public key and detached signature, then uploads it as one
object to an existing S3-compatible bucket. The destination must already have
Object Lock enabled and bucket versioning enabled; this client never creates
or changes buckets. The endpoint must be HTTPS. Public AWS endpoints use the
system trust store; private S3-compatible endpoints can use a private PEM CA
bundle pinned by SHA-256. Environment proxies and redirects are disabled.

The AWS credential file is canonical UTF-8 JSON with exactly `version`,
`access_key_id`, `secret_access_key`, and optional `session_token` fields. It
must be owned by the current user, mode `0600` or stricter, and a singly linked
regular file in an owner-controlled directory. Example field layout (replace
placeholders locally; do not commit or log credentials):

```json
{"access_key_id":"<access-key-id>","secret_access_key":"<secret-access-key>","session_token":"<optional-session-token>","version":1}
```

Write that object as sorted compact JSON with a trailing newline, then run
`chmod 600` on the credential file. The access key is used only for SigV4
requests over HTTPS. Grant only `s3:GetBucketObjectLockConfiguration` and
`s3:GetBucketVersioning` on the bucket, plus `s3:PutObject`, `s3:GetObject`,
`s3:PutObjectRetention` and `s3:GetObjectRetention` for the selected audit
prefix; do not grant bucket administration or delete permissions. The upload
requests an object-level `COMPLIANCE` retention period and uses
`If-None-Match: *`; an existing object is accepted only when its exact bytes,
version, compliance mode and remaining retention meet the requested policy.
Conflicting content, insufficient retention, an unversioned response or a
missing retention header fails closed. Repeating an archive only succeeds
when the existing object already satisfies the newly requested retention
period; this client never shortens or extends an existing lock. The client
verifies Object Lock and
Versioning configuration before uploading, then HEADs the returned version and
GETs that exact version for byte-for-byte readback.

```sh
python3 scripts/canary_audit_s3.py \
  --snapshot /private/audit-snapshot.json \
  --snapshot-sha256 "$SNAPSHOT_SHA256" \
  --public-key /private/reviewer-ed25519-public.pem \
  --reviewer-key-sha256 "$REVIEWER_KEY_SHA256" \
  --signature /private/audit-snapshot.sig \
  --credentials-file /private/s3-credentials.json \
  --endpoint https://s3.us-east-1.amazonaws.com \
  --region us-east-1 --bucket apexes-production-audit \
  --namespace production --retention-days 3650 \
  --receipt /private/audit-retention-receipt.json
```

For a private S3-compatible endpoint, additionally pass `--ca-file` and
`--ca-sha256` for the exact CA bundle bytes. The object key is deterministic:
`apexes-canary-audit/<namespace>/<snapshot-sha256>.json`. The receipt records
the bucket, key, immutable version ID, reviewer fingerprint, object-lock mode,
verified retention date and readback digest. It reports
`external_durability_verified=true` only after the remote metadata and exact
version bytes have been checked. Existing local snapshots remain
`external_durability_verified=false`; the archive receipt is the external
retention evidence. Receipt writes are exclusive and do not overwrite older
evidence. This archive path never changes the policy journal or sets
`deployment_authorized=true` / `production_qualified=true`.

CI exercises the S3 API contract against a local HTTPS fixture, including
SigV4 request validation, private credentials, Object Lock preflight,
conditional writes, retention enforcement and exact-version readback. CI does
not contact a real cloud bucket or use production credentials.
## Enforceable systemd shadow execution boundary (#274)

The local supervisor's PID/start-token/process-group fence is a lifecycle
control, not an operating-system sandbox. The optional systemd service now
adds a kernel-enforced boundary around the wrapper and every child in its
service cgroup:

- `PrivateNetwork=yes` gives the service a network namespace separate from the
  host. `RestrictAddressFamilies=AF_UNIX` additionally prevents creation of
  IPv4 and IPv6 sockets, so the shadow workload cannot open exchange, feed,
  remote database or Internet connections. Unix-domain sockets remain
  available for the systemd notification channel and local IPC.
- `CPUQuota=200%`, `MemoryMax=2G`, `MemorySwapMax=0`, `TasksMax=128`, and
  `LimitNOFILE=4096` bound CPU consumption, resident memory, swap, process
  count and open descriptors for the complete service cgroup. Memory, CPU and
  task accounting are enabled; `OOMPolicy=stop` makes an out-of-memory event
  fail the service rather than leave a partially healthy cohort member.
- The unit retains the unprivileged `apexes` identity, an empty capability
  bounding/ambient set, `NoNewPrivileges`, a read-only system filesystem,
  protected home/kernel/clock/hostname/control-group views, private temporary
  and device namespaces, restricted namespace creation, non-executable
  writable memory, SUID/SGID restrictions and native syscall architecture.
- The supervisor creates the child with an explicit environment allowlist
  rather than copying the service environment. Proxy variables, exchange API
  credentials, cloud credentials and ambient operator secrets are not passed
  to the executable. Shadow-only/order-disabled flags, release identity,
  workload identity and the monotonically increasing fence remain explicit.

Before it creates workload directories or starts a child, the systemd wrapper
actively attempts to create both IPv4 and IPv6 stream sockets. It proceeds only
when both families are denied with an address-family or permission error; an
unexpected error or a successfully created Internet socket refuses startup.
This is an in-context check of the active address-family restriction, not a
substitute for the separate network namespace: both controls are required.
The normal Unix-domain `sd_notify` path remains supported.

Run the offline static contract verifier before installing the unit:

```sh
python3 -B scripts/canary_sandbox.py
python3 -B -W error::ResourceWarning -m unittest discover \
  -s scripts -p test_canary_systemd_service.py -v
python3 -B -W error::ResourceWarning -m unittest discover \
  -s scripts -p test_canary_supervisor.py -v
```

The verifier rejects symlink/hard-linked, replaced, oversized, malformed or
duplicate-directive unit files; checks every required network/resource and
systemd hardening directive; and emits a deterministic JSON summary with
`static_contract_verified=true`, but always keeps
`deployment_authorized=false` and `production_qualified=false`. CI runs this
verifier on every test workflow. On the target Linux host, additionally run
`systemd-analyze verify` against the installed unit and inspect the loaded
manager properties after a controlled shadow instance has started, for
example `PrivateNetwork`, `RestrictAddressFamilies`, `CPUQuotaPerSecUSec`,
`MemoryMax`, `MemorySwapMax`, `TasksMax`, `LimitNOFILE`, `CapabilityBoundingSet`
and `NoNewPrivileges`. A static receipt does not prove that a host loaded the
unit or that a runtime cgroup/namespace was established.

These limits apply only when the workload is launched beneath the supplied
systemd unit. Direct invocation of `canary_supervisor.py` outside that service
has process fencing and a minimal environment but does not receive the
systemd network namespace or cgroup resource limits; it is not a production
sandbox. The isolated service deliberately cannot fetch live feeds or contact
an exchange. This increment hardens **shadow-only** execution; it is not a
live deployment, live cohort router, exchange reconciliation or trading
authorization. Multi-host fencing, atomic live-service switching and an
independent production rollback/recovery drill remain open, so #274 stays In
Progress.

## systemd-managed shadow canary service (#274)

`deploy/systemd/apexes-canary-shadow@.service` is an optional Linux service
unit for one **shadow-only** workload instance. It wraps the existing fenced
`canary_supervisor.py` process manager through
`scripts/canary_systemd_service.py`. It does not enable live mode, submit
orders, switch a live binary/config symlink, or authorize deployment. The
workload role is restricted to `stable` or `candidate`; the underlying
supervisor still launches each child with `--shadow-only`, `--orders-disabled`,
`APEXES_LIVE_TRADING_DISABLED=1`, a workload identity and a monotonically
increasing fencing generation.

The wrapper validates a canonical owner-private JSON config, creates state,
lock and work directories by walking path components without following
symlinks, and starts exactly one workload under the existing process-group
fence. `Type=notify` readiness is reported only after the supervisor confirms
the child is still alive with the selected release and fence. When enabled,
the systemd watchdog is pinged at half its advertised interval while the
child's identity/generation remains healthy. A child exit or fencing mismatch
causes a non-zero wrapper exit so systemd can clean up the remaining cgroup
and perform a bounded restart. `ExecStopPost` invokes `recover-stale` after
systemd's cgroup teardown; it never signals a stale/reused PID. Normal stop
sends `STOPPING=1` and asks the fenced supervisor to terminate the process
group. Restart attempts are limited to three within a 60-second window.

### Instance configuration

Install the service as the unprivileged `apexes` user/group. The unit uses
`StateDirectory=apexes-canary` and `RuntimeDirectory=apexes-canary`; the
wrapper creates these private child roots as needed. Put one canonical JSON
file at `/etc/apexes/canary/workloads/<instance>.json`, owned by `apexes` and
mode `0600`. Its parent directory must be owner-controlled and not group- or
world-writable. The exact fields are:

```json
{"artifact_root":"/var/lib/apexes/releases","database":"/var/lib/apexes-canary/policy.db","genesis_release":"/etc/apexes-canary/genesis.json","lock_root":"/run/apexes-canary/locks","poll_interval_ms":500,"role":"candidate","schema_version":1,"state_root":"/var/lib/apexes-canary/state","work_root":"/var/lib/apexes-canary/work","workload_id":"shadow-engine-a"}
```

`workload_id` must exactly match the systemd instance name and be a valid
identifier; `role` is either `stable` or `candidate`; polling is bounded to
100–5000 milliseconds. The database and release root should be provisioned
before starting the unit. The three writable roots must be distinct and must
not overlap. Intermediate path components must be non-writable by group/other,
except root-owned sticky shared directories such as `/tmp`; final writable
roots must remain owned by `apexes` and mode `0700`. Store policy DB/state/work files under the private state
`StateDirectory`, locks below `RuntimeDirectory`, and keep release artifacts
read-only. Never make the policy DB, release directory or workload config
writable by a different service principal.

### Install and operate

```sh
install -d -o root -g root -m 0755 /etc/apexes/canary/workloads
install -o apexes -g apexes -m 0600 shadow-engine-a.json \
  /etc/apexes/canary/workloads/shadow-engine-a.json
install -o root -g root -m 0644 deploy/systemd/apexes-canary-shadow@.service \
  /etc/systemd/system/apexes-canary-shadow@.service
systemd-analyze verify /etc/systemd/system/apexes-canary-shadow@.service
systemctl daemon-reload
systemctl enable --now apexes-canary-shadow@shadow-engine-a.service
systemctl status apexes-canary-shadow@shadow-engine-a.service
journalctl -u apexes-canary-shadow@shadow-engine-a.service
```

Use `systemctl stop apexes-canary-shadow@shadow-engine-a.service` for a
controlled stop. On a child failure the unit retries the same configured
shadow role after five seconds, subject to the start limit; it does not choose
or promote a new release. A successful wrapper exit is not evidence of live
execution, a live policy transition, exchange/account reconciliation,
external audit durability or production rollback readiness. The service unit
is a single-host shadow process integration step only; #274 remains In Progress
until safe atomic live deployment switching and independent production
recovery/rollback drills are implemented and qualified.

### Following approved stable-policy changes (schema v3)

Schema v1 remains the fixed-role service. Schema v2 with
`follow_policy=false` retains fixed-role behavior; v2 with
`follow_policy=true` now refuses before launching a workload. Migrate
policy-following stable services to schema v3, which requires an explicit
independent approval selection. Candidate-following mode remains refused.
Provision the namespace and canonical registry SHA-256 from the separately
trusted registry, not from a journal receipt or a newly supplied approval.
For example (substitute the independently selected registry digest):

```json
{"approval_selection":{"namespace":"shadow-eu","registry_sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},"artifact_root":"/var/lib/apexes/releases","database":"/var/lib/apexes-canary/policy.db","follow_policy":true,"genesis_release":"/etc/apexes-canary/genesis.json","lock_root":"/run/apexes-canary/locks","poll_interval_ms":500,"role":"stable","schema_version":3,"state_root":"/var/lib/apexes-canary/state","work_root":"/var/lib/apexes-canary/work","workload_id":"shadow-engine-a"}
```

The wrapper reads the policy journal in a read-only consistent snapshot.
Every promotion and rollback in the retained chain, including a candidate
abort that does not change stable, must carry a replay-valid two-person
receipt matching the selected namespace, registry digest and command signer
identities. A rollback to genesis is not a fresh genesis. Unsigned historical
events or a mixed-registry history refuse; do not silently adopt the newest
registry or rewrite the old journal to make it pass. A new trust-root
migration protocol is not provided. Keep the prior journal for audit and
independently establish a reviewed new policy history before changing roots.

Candidate-stage updates alone do not restart the child. A stable change is
followed only after selected approval admission, including a second replay
before the supervisor stops the old process and another immediately before
releasing the new child from its startup gate. This is receipt admission
under a trusted journal and coordinator, not cryptographic re-verification
of every historical signature, an atomic cross-process transaction, remote
attestation, or protection against a malicious database administrator.
Legacy fixed-role and read-only audit tools retain their existing scope.

An authorized coordinator retry now verifies the original signed statement,
registry, keys and signatures at the retained commit time against the
historical pre-transition state and exact retained receipt. It requires an
existing artifact verification receipt and never upgrades an unsigned
historical operation. Retrying an approved rollback after its target is no
longer available remains possible as historical evidence. A historical
retry neither refreshes approval nor re-verifies current artifact bytes,
and cannot authorize another deployment.

For an approved change the existing process-group supervisor stops the prior
shadow child and starts the selected stable artifact under a strictly newer
fencing generation. The supervisor checks that the policy snapshot is still
exactly the one approved both before the old child is stopped and immediately
before the replacement child is released from its startup gate. The service
then verifies the new process identity, fence and release digest before
reporting the new status to systemd. A changed journal during the switch is
refused; it never launches a release selected from a newer unreviewed state.

This is still a single-host **shadow-only** process switch. It does not change a
live binary/config pointer, grant deployment or order authority, route live
orders, coordinate multiple hosts, or prove exchange/account reconciliation.
The journal's approval receipt explicitly retains
`deployment_authorized=false`. Production live switching and independent
rollback/recovery drills remain open work under #274.

CI runs the wrapper contract tests on every build and checks the unit's
required directives and section/key syntax. Run `systemd-analyze verify` on the
target Linux host before enabling the unit. CI does not install a system
service or launch a production workload.

## Independent signed shadow approval evidence

`scripts/canary_approval.py` prepares and verifies a detached two-signature
statement for a proposed promotion or rollback. This is an **opt-in read-only
evidence verifier**, not a new mandatory policy gate. Existing policy commands
still accept actor/reviewer labels. Do not represent them as authenticated
merely because this tool exists.

An independently managed trust registry contains exactly version (integer 1),
namespace (a deployment-specific identifier), and identities (2–64 entries).
Each identity has exactly identity, role (`actor` or `reviewer`), and
key_sha256 (SHA-256 of the DER SubjectPublicKeyInfo of an Ed25519 public key).
Names and fingerprints must be unique, including across roles. Pin the SHA-256
of the canonical registry JSON (sorted keys, compact ASCII, trailing newline)
from a trusted source outside the verifier. Never derive the trusted pin from
unreviewed input during approval. Protect the namespace and trust pin against
substitution and rotate the registry when a key is revoked.

Prepare an exact policy command, including the current generation, actor,
reviewer and either the complete health evidence for promotion or the exact
rollback target. A coordinator-generated artifact verification field is not
permitted in the proposed command. The resulting statement binds the registry,
namespace, operation ID, complete current policy digest, complete proposed
command, predicted decision digest at issuance, and issuance/expiry seconds.
Validity is half-open and limited to five minutes. A candidate's health must
also satisfy the ordinary policy conditions again at verification time.

Example (private inputs and independently pinned registry digest required):

```sh
python3 scripts/canary_approval.py --registry registry.json \
  --registry-sha256 "$REGISTRY_PIN" prepare --database canary.db \
  --genesis-release genesis.json --operation promote-42 \
  --command promote.json --lifetime 60 > statement.json
```

Each participant independently reviews the entire statement and signs a
role-separated canonical message. The message command deliberately does not
require access to the coordinator database; signers must independently
review the current policy and operation, not blindly sign supplied bytes.

```sh
python3 scripts/canary_approval.py --registry registry.json \
  --registry-sha256 "$REGISTRY_PIN" message --statement statement.json \
  --role actor > actor.msg
openssl pkeyutl -sign -rawin -inkey actor.private.pem \
  -in actor.msg -out actor.sig
```

Repeat with the independently controlled reviewer key and reviewer role.
The coordinator verifies with the two public keys and raw detached signatures:

```sh
python3 scripts/canary_approval.py --registry registry.json \
  --registry-sha256 "$REGISTRY_PIN" verify --database canary.db \
  --genesis-release genesis.json --operation promote-42 \
  --statement statement.json --actor-key actor.public.pem \
  --actor-signature actor.sig --reviewer-key reviewer.public.pem \
  --reviewer-signature reviewer.sig
```

A successful receipt binds both identities, public-key fingerprints and
signature digests to the statement and policy snapshot. The verifier reads
the policy twice and refuses an observed change, but this is not an atomic
transaction or a durable one-time authorization; repeated verification may
succeed within the validity window. It never consumes an operation ID,
writes the journal, switches a process, grants trading permission or proves
that the two keys are controlled by independent humans. The reported
`deployment_authorized` and `journal_mutated` remain false.

Keep private keys separate and retain the original signed statement, registry,
trusted pin, keys and signatures alongside the receipt. Host clock, key
custody, trusted ancestors and trusted coordinator remain prerequisites.
Mandatory transaction-bound approval consumption, revocation enforcement
at the deployment boundary and live qualification are future work.

## Process-attributed local candidate health evidence

The existing health collector describes a selected observation window but
does not independently attribute the responding socket to a selected
candidate process. The optional read-only
`scripts/collect_bound_canary_health.py` joins a pinned running shadow cohort
receipt to its exact candidate workload, current policy generation,
supervisor fence, Linux process start identity and selected artifact/config.
It samples a single selected candidate, not the entire cohort.

Independently select and pin the cohort receipt bytes, boot ID, candidate
workload ID and its directly bound IPv4 loopback health port. Example
selection (replace placeholders with selected actual values):

```json
{
  "schema_version": 1,
  "cohort_id": "qualification-2026-12-07",
  "cohort_sha256": "<SHA-256 of retained cohort.json bytes>",
  "workload_id": "session-17",
  "boot_id": "<Linux kernel boot UUID>",
  "port": 8765
}
```

Use a protected token file for the selected candidate's read-only health
credential, not an order-capable token. Pin the exact selection bytes:

```sh
umask 077
python3 scripts/collect_bound_canary_health.py \
  --selection selected-workload.json --selection-sha256 "$SELECTION_PIN" \
  --state-root /var/lib/apexes-canary/cohorts \
  --artifact-root /var/lib/apexes-canary/artifacts \
  --database /var/lib/apexes-canary/policy.db \
  --genesis-release /etc/apexes-canary/genesis.json \
  --token-file /private/candidate-viewer-token \
  --duration 30 --interval-ms 150 > workload-health.json
```

This path is intentionally Linux-only, same user, same network namespace,
native executable, literal 127.0.0.1, direct HTTP/1.1, no proxies,
redirects, or TLS termination. It refuses interpreter artifacts,
unselected/changed policy, wrong boot, non-running/stable workloads,
changed files, missing process identity or wrong executable inode. It
uses existing artifact admission to hash both selected files at the
window boundaries. Process, fence and file identities are checked around
each connection. Before transmitting the bearer, the collector matches the
exact connected server/client tuple in the kernel TCP table to a socket
descriptor owned by the selected candidate. It repeats the check after
the bounded complete response. An unselected process on the selected port
receives no bearer or HTTP request. The health endpoint must keep the
connection open until attribution is complete and provide a single bounded
Content-Length response. Chunked, closing, redirected, malformed or
inconsistent projections refuse. Request reads use a monotonic two-second
budget and bounded kernel tables, descriptor scans and HTTP bodies.
The collector sends unauthenticated and independently generated incorrect
bearer challenges before and after the window and requires 401 or 403
responses to both. This checks the observed authentication behavior, not
credential provisioning or role-policy completeness.

At least 100 attributed samples over a 30–600 second window are required.
Each retained sample carries local receipt time, latency, HTTP status,
readiness and exact response digest. A valid 503 not-ready observation is
retained as such; a transport, attribution or malformed-response failure
refuses the whole collection, not a healthy partial result. Exit 0 means
all retained samples report ready, exit 2 includes not-ready samples, and
exit 1 means refusal with no complete receipt. The output includes selection
and policy digests, process/fence, sample counts, and nearest-rank p99.
It does not contain bearer values, raw health bodies or credential paths.

This is local process attribution under a trusted same-user supervisor
and kernel, not remote attestation. Descriptor ownership does not prove
exclusive ownership or protect against a malicious same-UID process,
descriptor sharing, kernel compromise, or a dishonest health endpoint.
Verifying the selected configuration file does not prove the process
actually consumed it. Readiness and feed/reconciliation flags remain the
endpoint's self-report. Clock and filesystem observations are not an
atomic snapshot. The output is intentionally not accepted as a policy
promotion health receipt: whole-cohort coverage, independent config
consumption, deployment authorization and execution authorization are
explicitly false. No process is started, stopped, routed or modified by
the collector. The integration suite launches only disposable native
fixtures via the existing shadow cohort executor; actual engine shadow
workload support, multi-host health acquisition, independent approvals
and live deployment/recovery qualification remain outstanding.

### Native finite shadow evaluation

The [native finite shadow workload](superpowers/specs/2026-12-08-apexes-native-shadow-workload.md)
implements the fenced supervisor launch contract with a real offline
paper/Drift evaluation, exclusive bound report and read-only receipt.
Its health remains explicitly non-promotable; live routing and
deployment qualification remain separate.

The [process-attributed native shadow result reviewer](superpowers/specs/2026-12-08-apexes-bound-native-shadow-result.md)
compares the running selected candidate’s authenticated receipt with its private
retained finite report; this remains explicitly non-promotable.

The [selected local shadow fence](superpowers/specs/2026-12-08-apexes-selected-shadow-fence.md)
requires cohort and systemd cleanup to compare the originally selected child
under the mutation lock, so a stale controller cannot adopt a replacement.

The [durable cohort startup handoff](superpowers/specs/2026-12-08-apexes-cohort-recovery-fence.md)
retains the exact prepared process in the cohort receipt before opening
its execution gate. An interrupted controller can stop a retained
selection; unrecorded or replaced processes require independent
reconciliation and produce a partial-stop result instead of an
unverified successful stop.
