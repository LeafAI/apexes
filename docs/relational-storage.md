# 8.2 — Relational storage audit and account configuration catalog

## Existing persistence inventory

| Domain | Existing authority | Remaining scope |
| --- | --- | --- |
| OMS orders and fills | PostgreSQL `OrderStore`, orders/fills DDL, exchange fill identity and recovery evidence | Deployment migration/retention/complete restore qualification |
| EMS parent orders and children | PostgreSQL EMS schema, dispatch/fill attribution journal and immutable checksum-pinned migration 1 | OMS migration ledger, complete cross-store recovery and retention |
| Managed strategy state | Owner-bound checkpoint head, startup claim, boundary and batch evidence | Independently selected coherent recovery and deployment qualification |
| Account capital | Opt-in PostgreSQL account capital state and operation journal | Live OMS integration and actual account reconciliation |
| Account registry | In-memory `AccountRegistry` | Runtime account enrollment and selection integration |
| Launch configuration | Per-process JSON and supervisor request; secrets resolved locally | Durable versioned selection and enforcement |

No existing order, execution, checkpoint or capital authority is replaced.

## Opt-in catalog

`apexes_engine::account_catalog::AccountCatalog` records immutable local UUID,
Binance network and credential alias (unique together by network and alias).
The alias is an identifier only: operators must not put secrets into it.
There is no exchange credential, DSN, unrestricted JSON, or secret lookup
in this catalog. The typed revision contains sorted unique supported
Spot symbols, validated live risk limits and optional positive stale
data timeout. No strategy binary, launch authorization or mainnet
confirmation is implied. A catalog UUID does not prove the ownership
or uniqueness of an actual exchange account.

`AccountCatalog::new(pool)` installs a schema-specific transaction-locked
migration, stores its SHA-256 and refuses unknown version or changed
migration checksum. Migration 1 is immutable; future migrations need
explicit ordered versions, no in-place editing. The caller must use
a fixed trusted schema/search path and PostgreSQL role. This bootstrap
does not migrate or validate existing OMS tables; EMS schema migrations are
managed independently.

Register exactly once with `register`; an exact repeat is idempotent
and a changed identity or conflicting alias is refused. `publish`
appends a new revision using compare-and-swap against the exact prior
receipt (or None for the first revision). Concurrent cooperating writers
are serialized on the account row. The revision receipt binds identity,
network, alias, revision and exact serialized payload using SHA-256.
`load` requires an independently selected receipt and verifies data;
`head` is inspection, not authorization. Never use head discovery as
a replacement for retained release selection after uncertain commit.
There is no automatic retry after an ambiguous publication.

Revisions are retained indefinitely by this API; no deletion, automatic
retention, rollback of head or destructive migration is implemented.
A separately retained historical receipt may be loaded without changing
head. Hashes are not signatures or protection against a privileged DB
administrator rewriting history. The API does not establish DB-level
immutability against arbitrary SQL. Maintain restricted database access,
independent receipt retention and deployment backups.

## EMS schema migration

`PostgresEms` applies immutable baseline migration 1 from
`crates/apexes-ems/src/postgres/schema.rs`. The ordered DDL statement list is
SHA-256 pinned in `ems_schema_migrations` and committed in the same transaction
as the schema changes under the existing schema advisory lock. Existing
pre-ledger installations are upgraded idempotently with the baseline `IF NOT
EXISTS` DDL before version 1 is recorded. Every subsequent startup verifies
the migration name/checksum, required columns, unique indexes and parent-child
foreign key; unknown future versions, checksum changes and external schema
drift fail closed. Future schema changes must add a new ordered migration and
must not edit migration 1.

The isolated backup/restore fixture now extracts the same immutable EMS
statement list, seeds the matching migration checksum, and verifies the
`ems_schema_migrations` row alongside parent/child and OMS records. The
cross-language fixture checksum is pinned by both Rust and Python tests.

## OMS schema migration

`OrderStore::new` and `AccountCapitalStore::new` now share one immutable OMS
schema ledger, `oms_schema_migrations`. Baseline migration 1 is the exact
ordered DDL/data-migration statement list in
`crates/apexes-oms/src/migrations.rs`; its SHA-256 commits the version, name,
and every statement byte sequence. It covers orders/fills, submission and EMS
identity, fill delivery sequencing, fee-conversion evidence, inventory owner,
parent-capital reservations/settlement, strategy checkpoint/boundary/batch
journals, and account-capital state/journal tables. All OMS constructors use
the same schema-scoped transaction advisory lock and ledger, so account
capital cannot independently create an unversioned subset of the OMS schema.

An existing unversioned database receives the additive, idempotent baseline
and only the explicit legacy submission-state backfill: rows with an exchange
order ID become `Accepted`, explicit `Rejected` rows remain `Rejected`, and
all other legacy submissions stay `Uncertain`. No age-based non-execution is
inferred. The migration and ledger insert commit atomically. Later startup
checks the contiguous migration sequence, exact name/checksum, required
tables/columns/types/indexes/sequences/constraints and foreign keys. Unknown
future versions, changed checksums and external schema drift refuse startup.
Future schema changes must append a new migration; migration 1 must never be
edited in place.

The PostgreSQL backup/restore fixture extracts the same OMS and EMS runtime
migration statement lists, seeds both exact ledger checksums, restores both
ledger rows alongside OMS/EMS/catalog/capital data, and independently verifies
the restored names and digests. It also exercises duplicate/invalid OMS
migration version and checksum-length constraints. This remains a synthetic
SQL restore test, not full application-level OMS/EMS recovery or exchange
reconciliation.

## Verification and remaining scope

```sh
cargo test --locked -p apexes-engine --test account_catalog -- --ignored --test-threads=1
python3 scripts/qualify_postgres_backup.py --pg-bindir "$(pg_config --bindir)"
```

Required CI runs the PostgreSQL tests: concurrent migration and CAS,
network/alias separation, exact historical load, invalid input,
corrupted payload and invalid migration refusal. The isolated recovery
drill now applies the actual catalog migration files and restores the
migration, identity and revision rows alongside synthetic OMS orders and
fills. It checks exact rows and duplicate identity/orphan config SQLSTATE
refusals. The #421 extension extracts EMS table DDL and the actual
dispatch/scoped-intent migration statements, plus the account capital
state and journal DDL. The fixture extracts the immutable EMS migration
statement list and ledger DDL, and seeds the same cross-language SHA-256
checksum used by the runtime. A single synthetic dump now preserves eleven
rows across ten tables, including an EMS parent with a pending dispatch, a
prior child dispatch linked to the OMS order/fill, and a two-entry
capital journal. The restored snapshot is compared exactly, including
the high-precision scoped intent ordinal, decimal quantities and opaque
journal text. Eight additional constraint refusals verify duplicate
scoped intents, dispatch IDs, capital operations and journal sequences,
invalid journal sequence/head values, and orphan parent/account
references. Both source and target are checked for the fixture's
EMS/OMS relationships and contiguous capital journal head.

These checks use synthetic SQL fixtures, not Rust application replay.
The journal payloads are deliberately opaque; codec compatibility,
resuming an EMS algorithm, reconciling exchange state, crash consistency
and full production recovery are not demonstrated. No production
database or exchange is accessed by the drill.

Remaining: supervisor/engine integration with independently approved
configuration receipt, full application-level OMS/EMS and journal recovery,
backup retention and least-privilege role enforcement. Feature row 8.2 is not
marked done.

PostgreSQL EMS restart qualification now checks the retained Iceberg child
journal before resuming dispatch. Every prior child must be known to the OMS
sink and terminal before another visible slice is submitted; malformed,
non-contiguous, duplicated, missing or over-capacity child history latches
recovery refusal. The isolated PostgreSQL qualification exercises both safe
resume and missing-child refusal. This closes one concrete dispatch-recovery
case but is not a full strategy callback replay or production recovery drill.

The account-wide Spot collection sequence now also queries complete
`myTrades` history for each selected symbol after the wallet observation. It
requires an exact match against the selected OMS fills and retains the
symbol-scoped exchange trade identities and values, collection window, owner,
and completeness marker in the checksummed portable collection receipt.
Incomplete, mismatched, untracked, foreign, duplicated or over-capacity trade
history prevents collection; the receipt remains historical evidence and is
not a startup permit. This strengthens the exchange-account side of the
application recovery preview, but does not replay the OMS/EMS journals or
prove a production database backup/restore lifecycle.


## Coherent catalog history verification

`AccountCatalog::verify_history` checks a registered account's complete retained
revision sequence in a read-only repeatable-read transaction against an
independently retained identity and ordered receipt for every revision. An empty
history requires an independently selected registered identity. Missing, extra,
reordered, altered or identity-mismatched revisions refuse verification. Reads
are bounded to 1,024 revisions and 32 MiB of retained payload and digest bytes,
with the existing individual payload and typed configuration validation.
The review is historical consistency evidence, not a new launch authorization
or a guarantee against a privileged writer. It does not change migration 1,
publication, retention or runtime selection behavior.

2026-12-03: the extended catalog concurrency/restart integration test passed
on a disposable socket-only PostgreSQL 17 cluster. Strict Clippy for the
engine library and catalog integration target passed. The two other catalog
service-dependent cases were not executed locally in this increment.
The OMS migration ledger, deployment-specific retention and complete recovery
remain open.

`AccountCatalog::export_history` also returns portable `CatalogHistoryEvidence`
containing the exact retained payload strings and their revision digests,
not reconstructed JSON. Keep the `CatalogSelection` (account identity and
ordered receipts) independently. The evidence encoder and decoder require
that selection, enforce a 128 MiB wire bound in addition to the raw history
limits, and verify each typed configuration and original byte commitment.
Offline verification needs no database. A later database change cannot
invalidate an already retained historical bundle, but that bundle is not
proof of the current database head or launch approval. No import or repair
operation is provided. Treat credential aliases as private operational metadata.

2026-12-03: disposable PostgreSQL concurrency/restart/export qualification
passed, including exact wire round-trip and refusal of deleted/reordered rows,
payload byte changes, substituted identity, unsupported schema and mismatched
selection. Targeted strict Clippy passed. The other two existing catalog
integration scenarios remain to be executed locally.


2026-12-05: OMS baseline migration 1 is checksum-pinned and applied through a
single schema-scoped ledger shared by order and account-capital stores. Five
PostgreSQL migration tests passed on an isolated socket-only cluster, covering
concurrent/idempotent startup, legacy baseline adoption, conservative
submission-state backfill, checksum tampering, index/type drift and unknown
future versions. The synthetic backup/restore drill now carries and verifies
both OMS and EMS migration ledgers; PostgreSQL 16.15 restored all 18 table
snapshots and passed the migration/relationship/constraint checks. This still
does not qualify production retention, least-privilege roles, actual account
reconciliation or application-level recovery.

## Independently selected live account configuration

Mainnet launch requests now carry a `CatalogRuntimeSelection` inside the
promotion selection. It contains the independently retained account identity,
the complete ordered receipt chain, an exact catalog history evidence export,
and one explicitly selected configuration receipt. The supervisor validates
this evidence before starting or reusing a gateway, then checks that its network,
credential alias, symbols, risk limits and stale-data timeout exactly match the
requested live runtime. The engine repeats the same verification when it loads
the launch configuration, before strategy startup or live recovery. A mutable
catalog head is never consulted to choose a runtime configuration.

The selected receipt may identify a historical revision; it is not silently
replaced by the latest head. Missing, reordered, incomplete, altered or
identity-mismatched history and a selected receipt outside that history are
refused. Evidence is bounded by the catalog's history limits and a 128 MiB wire
limit. Testnet qualification remains compatible with direct launch settings;
when testnet includes a catalog selection, it is checked against the same
runtime fields.

This is integrity and selection evidence, not a digital signature or a
complete operator-authorization system. The catalog digest is not protected
against an actor who can rewrite both the database and independently retained
receipts, and the launch-config file remains part of the trusted supervisor to
engine boundary. Retain the selected receipt independently of the catalog and
protect launch-config files and supervisor access accordingly.

The supervisor API accepts the evidence through `PromotionRuntimeConfig` and
rejects a missing or mismatched mainnet selection during request validation,
before credential resolution, gateway startup, or session-file creation. The
engine independently revalidates the serialized selection on config load. The
current graphical launcher does not yet collect/export this selection, so its
mainnet path fails closed until that UI workflow is added; testnet launch is
unaffected. This intentionally avoids silently falling back to mutable or
operator-typed mainnet account settings.

### Graphical mainnet account-receipt workflow

The graphical launcher accepts an independently retained `CatalogSelection`
JSON file (the immutable account identity and complete ordered receipt chain),
a selected historical revision, and a destination for the portable runtime
evidence. The operator chooses the Postgres URL already used by the session.
The launcher verifies the selection against one consistent catalog snapshot,
exports the exact selected revision plus its full history, and creates the
portable evidence file with owner-only permissions without overwriting an
existing path. A separate load action revalidates the portable file offline;
it is suitable for restoring the selection after restarting the UI or for
transferring the independently retained evidence to another trusted host.

The mainnet launch button stays disabled until valid evidence is loaded. The
UI checks that the selected evidence matches the current network, credential
alias, symbols, risk limits and stale-data timeout, and the supervisor and
engine repeat those checks at their trust boundaries. Changing any of those
fields after evidence selection therefore invalidates the launch until the
operator selects evidence for the exact requested configuration. Receipt
files contain account identifiers, aliases, config and digests, never exchange
API credentials. Protect them as operational evidence; the file is not a
cryptographic operator signature or exchange-account ownership proof.

The imported receipt-chain file has this JSON shape (the SHA-256 values and
account ID must come from the independently retained operator evidence):

```json
{
  "identity": {
    "account_id": "00000000-0000-0000-0000-000000000042",
    "network": "mainnet",
    "credentials_ref": "binance-main"
  },
  "receipts": [
    { "account_id": "00000000-0000-0000-0000-000000000042", "revision": 1, "sha256": "<64 lowercase hex characters>" }
  ]
}
```

Receipts must cover the complete ordered revision sequence beginning at one.
The selected revision field chooses one of those exact receipts; it does not
implicitly choose the current database head. The output path must not already
exist, so an earlier retained evidence file cannot be overwritten by mistake.

## Restricted PostgreSQL runtime principal

The OMS, account catalog, EMS and promotion journal now have explicit
no-DDL runtime paths. Keep schema migration and application execution on
separate PostgreSQL logins. Use a dedicated `apexes` schema and include it in
the database URL's trusted `search_path`; do not apply this schema-local grant
policy to a shared `public` schema.

Provision two direct-login principals under a database administrator:

- `apexes_owner`: owns the `apexes` schema and is used only by the migration
  command. It must not be a superuser or have `CREATEDB`, `CREATEROLE`,
  `REPLICATION`, or `BYPASSRLS`.
- `apexes_runtime`: used by the UI and engine. It must not own the database,
  schema, tables, sequences, functions or types; it must not be a member of
  any other role; and it must not have elevated role attributes, database or
  schema `CREATE`, table `TRUNCATE`/`REFERENCES`/`TRIGGER`/`MAINTAIN`, or
  sequence `UPDATE` (`setval`). It needs database `CONNECT` and schema `USAGE`.

Set the two role passwords interactively with `psql`'s `\password` command;
never put passwords in the repository, shell history, command line or logs.
Create the schema with `apexes_owner` as its owner, then run the deployment
migration binary as that owner:

```sh
APEXES_POSTGRES_MIGRATION_URL='postgres://apexes_owner@db.example/apexes?options=-csearch_path%3Dapexes' \
  cargo run --locked -p apexes-engine --bin apexes-postgres-migrate
```

The binary refuses the `public` schema, superusers, database owners, roles
with elevated attributes or memberships, and principals that do not own the
selected schema. It applies the immutable OMS, account-catalog, EMS and
promotion migrations without starting a trading engine, order manager,
scheduler or exchange connection. It checks the connected database identity
between migration stages and never prints the DSN.

After migrations, apply `scripts/grant_postgres_runtime.sql` as a database
administrator using `APEXES_POSTGRES_ADMIN_URL`, setting `schema_name=apexes`,
`runtime_role=apexes_runtime` and `owner_role=apexes_owner`. The script grants
database `CONNECT`, revokes database/schema `CREATE`, grants runtime schema
`USAGE`, DML on operational tables, `SELECT` only on
migration ledgers, and sequence `USAGE`/`SELECT` (not `UPDATE`/`setval`). It also removes direct
excessive grants from the runtime role and `PUBLIC`, and
sets matching default privileges for future objects created by the owner
role. It does not create roles, transfer ownership or grant role membership.
Privileges inherited from another role are not silently repaired: runtime
preflight rejects any role membership or excessive effective privilege.

`OrderStore::new_runtime(url, expected_identity)` opens a pre-migrated schema,
checks the independently selected connected database identity on pool
connections, verifies the exact OMS migration ledger and schema, rejects
owner/elevated roles and excessive/missing grants, and performs no migration
or DDL. `new_runtime_with_health` also latches the supplied health gate on an
identity or privilege refusal. `AccountCapitalStore::new_runtime(pool)`
provides the same no-migration OMS schema/role checks. The catalog, EMS and
promotion stores expose corresponding no-migration constructors; catalog and
EMS verify their immutable ledgers, while promotion verifies its expected
columns/constraints and object grants.

Set `APEXES_POSTGRES_RUNTIME_ROLE_REQUIRED=1` in the operator application's
environment and configure `ems_postgres_url` with the restricted runtime
login plus the dedicated schema in `search_path`; the flag does not replace
credential/DSN configuration. This selects the restricted path for catalog
inspection/export, engine OMS startup, EMS recovery and the promotion journal.
The supervisor explicitly allow-lists this one setting to the engine. When
set, these paths verify the corresponding immutable migration ledger and
object grants without running migration DDL; when absent/`0`, the existing
migration-capable behavior is preserved for development. Any other value
fails closed. The verifier does not replace OS-level secret isolation, TLS
policy, backup storage, or privileges in unrelated schemas.

The runtime flag is opt-in. The isolated PostgreSQL qualification harness
verifies both refusal and positive paths: it provisions separate schema-owner
and non-owner runtime logins, applies all migrations as the owner, applies the
runtime grant policy, then opens OMS, account-capital, catalog, EMS and
promotion stores through the restricted login. It also exercises OMS order
DML and catalog publication, confirms DDL is denied, and revokes a required
runtime privilege to prove that a fresh OMS preflight refuses the changed
role. These are synthetic local-cluster qualifications, not production
credential or deployment evidence. A positive end-to-end test using the
restricted login through the full graphical-launcher/supervisor/engine
lifecycle, including live privilege-change revocation across all pools,
remains required before claiming production qualification. Existing
owner/superuser deployments continue to work through legacy constructors and
are not thereby least-privilege qualified.

### Optional real supervisor/engine runtime-role qualification

The isolated role harness also supports an opt-in real process-chain check. Set
`APEXES_TESTNET_API_KEY` and `APEXES_TESTNET_API_SECRET` to disposable Binance
Spot testnet credentials before running
`python3 -B scripts/qualify_postgres_runtime_role.py --pg-bindir "$(pg_config --bindir)"`.
When both are present, the harness builds the real engine and gateway, then
runs the ignored `restricted_runtime_role_survives_real_supervisor_engine_lifecycle`
test through the actual supervisor. The test uses the ephemeral cluster's
restricted `apexes_runtime` URL, verifies the supervisor passes the explicit
runtime-role flag, requires a successful engine launch, and stops the session
through the supervisor. Without testnet credentials, the synthetic role suite
runs as usual and the report marks the real lifecycle check as not qualified.
This remains testnet integration evidence, not proof of production account
credentials, deployment hardening, backup retention or recovery objectives.

### Operator-set PostgreSQL recovery objectives

The synthetic named-PITR drill proves that PostgreSQL can recover to an exact
restore point in an isolated cluster; its measured startup time is not a
production RTO. The paired backup inventory review also requires operator
policy and independent successful restore receipts, but neither mechanism
establishes production recovery objectives. Production owners must explicitly
set RPO, RTO and evidence freshness limits for each deployment; no universal
values are assumed by this repository.

`scripts/verify_postgres_recovery_objectives.py` provides a read-only review
contract for an actual, separately executed deployment recovery drill. The
operator supplies a pinned policy JSON, a separately pinned drill receipt, an
artifact directory and a trusted UTC `--as-of` timestamp. The policy binds a
deployment identifier, reviewer, maximum RPO seconds, maximum RTO seconds and
maximum evidence age. The receipt records the incident instant, recovered
point, restore start and service-restored instant, a database-identity digest,
and SHA-256/size bindings for the base backup, WAL archive and application
recovery report. Receipt schema v1 remains accepted as legacy evidence, but it
reports `application_recovery_verified=false` because that artifact is opaque.
Receipt schema v2 requires the application-recovery artifact to be a bounded,
exact-schema JSON attestation. It binds the deployment, drill and database
identity; supervisor/engine readiness and stop timestamps; OMS and EMS journal
sequence/digest/replay outcomes; checkpoint owner/epoch/sequence/digest and
restore outcome; and a complete, matched account-reconciliation receipt
identity. The checker validates these fields and their cross-bindings, hashes
the three top-level artifacts plus the four component evidence files without
extracting or executing them, and refuses
symlinks, hard links, duplicate paths/content, changed files, unpinned
metadata, inconsistent timestamps and mismatched deployment identity, then
reports measured RPO/RTO and whether the explicit limits were met.

Example (all paths and digests must refer to independently retained evidence):

```sh
python3 scripts/verify_postgres_recovery_objectives.py \
  --policy private/postgres-recovery-policy.json \
  --policy-sha256 "$EXPECTED_POLICY_SHA256" \
  --receipt private/postgres-recovery-drill.json \
  --receipt-sha256 "$EXPECTED_RECEIPT_SHA256" \
  --artifact-root private/postgres-recovery-artifacts \
  --as-of "$TRUSTED_REVIEW_UTC_EPOCH"
```

Exit 0 means the pinned evidence meets the supplied RPO/RTO/freshness limits;
exit 1 means well-formed evidence misses at least one limit; exit 2 means the
evidence is refused. Without reviewer-signature arguments, the result sets
`reviewer_authenticated=false`. An optional Ed25519 approval can authenticate
the policy-named reviewer: the caller supplies the reviewer's public key, its
SHA-256 fingerprint over DER SubjectPublicKeyInfo, and a detached 64-byte
signature over a domain-separated statement containing the exact pinned policy
digest, receipt digest and trusted review instant. The fingerprint must come
from an independently maintained reviewer trust record; a key included only in the
evidence bundle is not a trust anchor. The policy file is separately pinned,
so its `reviewer` field identifies the approver whose key is expected. The
receipt's `reviewer` remains the operator who performed the drill and may be a
different person.

Create or provision the reviewer's Ed25519 key outside the evidence directory.
Keep the private key in the reviewer's protected signing environment; never
put it in Git, CI artifacts or the evidence bundle. For a new key, the public
key fingerprint can be calculated as follows:

```sh
openssl genpkey -algorithm ED25519 -out reviewer-private.pem
openssl pkey -in reviewer-private.pem -pubout -out reviewer-public.pem
openssl pkey -pubin -in reviewer-public.pem -outform DER | sha256sum
```

The paired backup-retention inventory reviewer signs a domain-separated
statement over the exact pinned policy digest, inventory digest and trusted
review instant. This prevents a signature from being replayed for a different
inventory, policy revision, review time or review type:

```sh
POLICY_SHA256=$(sha256sum private/backup-policy.json | cut -d ' ' -f 1)
INVENTORY_SHA256=$(sha256sum private/backup-inventory.json | cut -d ' ' -f 1)
printf 'APEXES-REVIEW-SIGNATURE-V1\npostgres_backup_retention\n%s\n%s\n%s\n' \
  "$POLICY_SHA256" "$INVENTORY_SHA256" "$TRUSTED_REVIEW_UTC_EPOCH" \
  > private/retention-review-message.bin
openssl pkeyutl -sign -inkey reviewer-private.pem -rawin \
  -in private/retention-review-message.bin \
  -out private/retention-review.sig
python3 scripts/backup_inventory.py \
  --policy private/backup-policy.json --policy-sha256 "$POLICY_SHA256" \
  --inventory private/backup-inventory.json --inventory-sha256 "$INVENTORY_SHA256" \
  --artifact-root private/backup-artifacts --as-of "$TRUSTED_REVIEW_UTC_EPOCH" \
  --reviewer-public-key reviewer-public.pem \
  --reviewer-key-sha256 "$TRUSTED_REVIEWER_KEY_SHA256" \
  --reviewer-signature private/retention-review.sig
```

The retention report sets `reviewer_authenticated=true` only after checking
the independent DER key fingerprint and the signature over those exact input
digests and review time. It still never authorizes deletion or marks the
backup system production-qualified.

After reviewing the policy and exact recovery-objective receipt, the
designated reviewer signs a domain-separated statement over both pinned
digests and the trusted review instant:

```sh
printf 'APEXES-REVIEW-SIGNATURE-V1\npostgres_recovery_objectives\n%s\n%s\n%s\n' \
  "$EXPECTED_POLICY_SHA256" "$EXPECTED_RECEIPT_SHA256" \
  "$TRUSTED_REVIEW_UTC_EPOCH" > private/recovery-review-message.bin
openssl pkeyutl -sign -inkey reviewer-private.pem -rawin \
  -in private/recovery-review-message.bin \
  -out private/reviewer-approval.sig
```

Then supply the independently trusted DER fingerprint and the signature:

```sh
python3 scripts/verify_postgres_recovery_objectives.py \
  --policy private/postgres-recovery-policy.json \
  --policy-sha256 "$EXPECTED_POLICY_SHA256" \
  --receipt private/postgres-recovery-drill.json \
  --receipt-sha256 "$EXPECTED_RECEIPT_SHA256" \
  --artifact-root private/postgres-recovery-artifacts \
  --as-of "$TRUSTED_REVIEW_UTC_EPOCH" \
  --reviewer-public-key private/reviewer-public.pem \
  --reviewer-key-sha256 "$TRUSTED_REVIEWER_KEY_SHA256" \
  --reviewer-signature private/reviewer-approval.sig
```

The verifier accepts only Ed25519 SubjectPublicKeyInfo keys, checks the
independent public-key fingerprint, verifies the signature over the exact
pinned policy/receipt digests and review time, and refuses symlinks, hard links,
nonregular files, changed metadata or a non-64-byte signature. All three reviewer arguments
must be supplied together. A successful result reports
`reviewer_authenticated=true`, the policy-named reviewer, and the public-key
and signature digests. This establishes possession of the key mapped to that
reviewer by the external trust record; it does not establish the quality of
the review, key custody, authorization policy, revocation status or human
identity beyond that mapping.

Even with a valid signature, `production_qualified`, `retention_authorized`
and `deletion_authorized` always remain false. The checker does not provision,
operate or observe the production backup system. A production sign-off still
requires proof of actual database and backup identities,
encrypted/off-site/immutable retention evidence, an application-level
OMS/EMS/checkpoint recovery drill, and operational ownership of the approved
objectives. The operator procedure and blank packet are the
[restore-and-restart drill](postgres-restore-drill-runbook.md) and its
[evidence template](postgres-restore-drill-evidence-template.md). Filling
the template is not production qualification. No retention or deletion
action is exposed by this tool.

Policy JSON has exactly these fields: `schema_version` (1), `policy_id`,
`deployment`, `reviewer`, `max_rpo_seconds` (0–31,536,000),
`max_rto_seconds` (1–31,536,000) and `max_evidence_age_days` (1–3,650).
The receipt has exactly `schema_version` (1 or 2), `deployment`, `drill_id`,
`reviewer`, `outcome` (`passed`), `incident_at`, `recovery_point_at`,
`recovery_started_at`, `service_restored_at`, `database_identity_sha256` and
`artifacts`. Each of `base_backup`, `wal_archive` and `application_recovery`
inside `artifacts` has exactly `file`, `bytes` and `sha256`. In schema v2, the
application-recovery file contains schema version 1 and exact `deployment`,
`drill_id`, `database_identity_sha256`, `outcome`, `supervisor`, `oms`, `ems`,
`checkpoint` and `account_reconciliation` fields. Supervisor evidence binds
`session_id`, `started_at`, `engine_ready_at`, `stopped_at` and `outcome`;
OMS/EMS evidence each binds `journal_sequence`, `journal_sha256`,
`replay_outcome` and an `evidence` file spec; checkpoint evidence binds `owner`,
`epoch`, `sequence`, `sha256`, `restore_outcome` and an `evidence` file spec;
account reconciliation binds `account`, `sequence`, `receipt_sha256`,
`complete`, `matched`, `outcome` and an `evidence` file spec. Each component
file spec has exactly `file`, `bytes` and `sha256`; names and content digests
must be unique across all seven evidence files. The account reconciliation
receipt digest must equal its referenced file digest. All outcomes must be
passed, identities and digests are validated, and supervisor timestamps must
enclose service restoration. This is a reviewer-pinned attestation schema,
not independent replay of the referenced journals or validation of the venue
receipt's origin. Artifact names are flat ASCII filenames relative to the
private artifact root; directories, URLs and paths are not accepted. Metadata
and artifact contents are pinned independently by the caller-supplied SHA-256
values.

A schema-v2 application-recovery attestation has this shape (all identifiers,
timestamps, sequence values, paths and digests below are illustrative):

```json
{
  "schema_version": 1,
  "deployment": "production-a",
  "drill_id": "drill-2026-12-01",
  "database_identity_sha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "outcome": "passed",
  "supervisor": {
    "session_id": "recovery-session-1",
    "started_at": 1999996500,
    "engine_ready_at": 1999996800,
    "stopped_at": 1999997100,
    "outcome": "passed"
  },
  "oms": {
    "journal_sequence": 100,
    "journal_sha256": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
    "replay_outcome": "passed",
    "evidence": {"file": "oms-journal.json", "bytes": 2048, "sha256": "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"}
  },
  "ems": {
    "journal_sequence": 25,
    "journal_sha256": "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
    "replay_outcome": "passed",
    "evidence": {"file": "ems-journal.json", "bytes": 1024, "sha256": "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"}
  },
  "checkpoint": {
    "owner": "oms-checkpoint-owner",
    "epoch": 7,
    "sequence": 100,
    "sha256": "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
    "restore_outcome": "passed",
    "evidence": {"file": "checkpoint.json", "bytes": 512, "sha256": "1111111111111111111111111111111111111111111111111111111111111111"}
  },
  "account_reconciliation": {
    "account": "spot-main",
    "sequence": 50,
    "receipt_sha256": "2222222222222222222222222222222222222222222222222222222222222222",
    "complete": true,
    "matched": true,
    "outcome": "passed",
    "evidence": {"file": "account-reconciliation.json", "bytes": 768, "sha256": "2222222222222222222222222222222222222222222222222222222222222222"}
  }
}
```

RPO is calculated as `incident_at - recovery_point_at`; RTO is
`service_restored_at - incident_at`. The four UTC Unix timestamps must be
monotonic (`recovery_point_at <= incident_at <= recovery_started_at <=
service_restored_at`) and no later than the explicit review instant. The
checker requires a non-empty application recovery report artifact so a
successful physical restore cannot be mistaken for successful OMS/EMS
application recovery. For receipt v1 that artifact is opaque and the output
explicitly reports it unverified. For receipt v2 the checker parses the
structured attestation, verifies its supervisor/engine lifecycle timestamps,
checks OMS/EMS/checkpoint/account evidence references and hashes all referenced
files. It still does not independently replay those journals or authenticate
the external venue's account-reconciliation source; the deployment recovery
owner must review the underlying evidence.
The receipt's database identity digest must be obtained from the actual
restored database and bound to the deployment's independently retained
identity evidence. The checker validates digest syntax, not the truth of
that assertion.

A minimal policy example (replace every value with approved deployment
values; these numbers are illustrative only and are not project defaults):

```json
{
  "schema_version": 1,
  "policy_id": "production-recovery-policy-v1",
  "deployment": "production-a",
  "reviewer": "storage-owner",
  "max_rpo_seconds": 300,
  "max_rto_seconds": 1800,
  "max_evidence_age_days": 90
}
```

The evidence receipt is created by the deployment's independently controlled
drill process after it captures and restores the real artifacts. Do not create
a passing receipt by copying values from the synthetic PITR output. The
verifier deliberately has no command to create or modify a receipt, and no
receipt alone is an authenticated sign-off.

The receipt shape is intentionally explicit; all hashes must be computed from
the actual independently retained artifacts, and the times must come from the
deployment's incident and recovery records:

```json
{
  "schema_version": 1,
  "deployment": "production-a",
  "drill_id": "drill-2026-12-01",
  "reviewer": "recovery-reviewer",
  "outcome": "passed",
  "incident_at": 1796083200,
  "recovery_point_at": 1796082900,
  "recovery_started_at": 1796083260,
  "service_restored_at": 1796084100,
  "database_identity_sha256": "<64 lowercase hex characters>",
  "artifacts": {
    "base_backup": {"file": "base.tar", "bytes": 123, "sha256": "<64 lowercase hex characters>"},
    "wal_archive": {"file": "wal.tar", "bytes": 456, "sha256": "<64 lowercase hex characters>"},
    "application_recovery": {"file": "application.json", "bytes": 789, "sha256": "<64 lowercase hex characters>"}
  }
}
```

## S3 Object Lock and off-site replica review

The offline `scripts/verify_s3_object_lock_retention.py` checker reviews a
separately captured S3 Object Lock receipt against the exact digest-pinned
PostgreSQL/ClickHouse backup inventory. It refuses unversioned buckets,
missing Object Lock, non-COMPLIANCE object retention, insufficient remaining
retention, an unapproved replica bucket, incomplete per-object replication,
or a replica whose version, byte count, digest, or own COMPLIANCE retention is
not independently recorded. The receipt must cover exactly the two database
artifacts in every inventory pair; extra, missing, duplicated, or substituted
objects are rejected. Optional Ed25519 approval uses a domain-separated
signature over the policy digest, receipt digest, and review time.

Capture the source and destination bucket versioning, Object Lock configuration
and replication configuration with read-only `aws s3api get-bucket-versioning`,
`get-object-lock-configuration`, and `get-bucket-replication` calls. For every
inventory object version, capture `head-object`, `get-object-retention`, and
`get-object-legal-hold`; repeat the object/version checks against the configured
replica bucket after replication reports `COMPLETED`. Build the receipt from
those exact responses, recording source and replica version IDs, byte counts,
checksums, retention modes/deadlines and legal-hold states. Pin the receipt and
policy digests independently before review:

```sh
python3 -B scripts/verify_s3_object_lock_retention.py \\
  --policy retention-policy.json --policy-sha256 "$POLICY_SHA256" \\
  --inventory backup-inventory.json --inventory-sha256 "$INVENTORY_SHA256" \\
  --receipt s3-object-lock-receipt.json --receipt-sha256 "$RECEIPT_SHA256" \\
  --as-of "$REVIEW_EPOCH"
```

The checker is deliberately offline: it does not call AWS, mutate retention,
change legal holds, delete objects, or establish that the capture operator
queried the genuine intended account. Preserve raw command outputs, account and
role identity, region, bucket ARN, request IDs, and capture provenance alongside
the normalized receipt. Reviewer authentication is separate from production
qualification. Even a passing signed review reports
`production_qualified: false` and `deletion_authorized: false`; it is not a
retention controller or a substitute for restore drills and deployment review.

The S3 Object Lock receipt policy also pins the source AWS account ID, region and
bucket ARN, together with the expected replica account, region and bucket ARN.
Cross-account and cross-region replication are independently required by
policy and are verified against those exact identities; bucket names alone do
not establish an off-site destination.
