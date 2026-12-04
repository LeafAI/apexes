# 10.4 — Versioned shadow canary policy

This opt-in, local SQLite policy journal is separate from strategy
promotion authorization (F07.01) and the production release dossier
(F07.03). It never launches a process, routes orders or changes the
live configuration. Its CLI always reports deployment_authorized=false.

## Release and health binding

Supply immutable genesis and candidate release JSON objects with exactly
commit (40 lowercase hex digits), artifact_sha256 and config_sha256
(64 lowercase hex digits each). The release ID is SHA-256 of the sorted
compact JSON bytes. Select these independently from actual retained
release artifacts; the policy does not verify artifact bytes or
authenticate release provenance.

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

Initialize a new journal explicitly with `init`, then inspect the policy
and submit a single reviewed command. `inspect` opens an existing journal
read-only; `apply` requires an existing journal and validates the genesis
inside its write transaction. Neither implicitly creates a missing journal.
This is a CLI compatibility change. Never initialize a replacement for a
lost journal without independently reconciling the retained history.

```sh
python3 scripts/canary_release.py --database /private/canary.db --genesis-release /private/genesis.json init
python3 scripts/canary_release.py --database /private/canary.db --genesis-release /private/genesis.json inspect
python3 scripts/canary_release.py --database /private/canary.db --genesis-release /private/genesis.json apply --operation rollback-42 --command /private/rollback.json
```

Example rollback command (replace the target digests and generation with
the exact independently reviewed values):

```json
{"kind":"rollback","generation":2,"actor":"operator-a","reviewer":"operator-b","target":{"commit":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","artifact_sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","config_sha256":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}}
```

A rollback during a canary discards the candidate and preserves stable.
After promotion it selects exactly the immediately previous release and
clears the rollback slot; no arbitrary target or repeated toggle.
The command is a policy selection, not an executable rollback of a live
engine. Actual deployment needs separate authenticated approval, artifact
verification, shutdown and reconciliation, and independently qualified
execution fencing. Do not infer authorization from a successful retry.

## Qualification

```sh
python3 -m unittest discover -s scripts -p test_canary_release.py -v
```

The policy tests cover deterministic cohort selection, concurrent
generation races, stale/wrong/failed health, exact rollback, restart,
idempotency, tampered retained state, explicit journal initialization,
read-only inspection and malformed input refusal. Policy documents must be
singly linked regular UTF-8 JSON objects, 1–8192 bytes, with no duplicate
fields or nonfinite constants. Leaf reads reject symlinks and special files
and check observed metadata changes. The database and all input ancestors
still require a trusted private local directory; this is not an atomic
filesystem snapshot or protection against journal replacement.
CI runs them without production credentials.

Remaining scope: actual shadow executor/cohort routing, authenticated
health acquisition, deployment supervisor, safe binary/config switch
and verified prior artifact, external durable audit, service restart
and live rollback/reconciliation drills. The authoritative 10.4 row
remains unchanged.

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
