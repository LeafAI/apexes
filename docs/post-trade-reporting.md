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
unresolved evidence, not a booked execution. Schema version 2 adds a
stable `refusal_reason` code to refused-operation exceptions when the pure
replay can classify the command and pre-transition state (for example,
insufficient available balance, strategy allocation unavailable, an invalid
terminal fill set or an exposure limit refusal). These codes are deterministically
recomputed from the retained journal; they are not separately persisted raw
operator messages, exchange rejection reasons or legal conclusions. Frozen
outcomes remain distinct and do not receive a guessed refusal code. A frozen
report is not permission to resume, nor evidence of complete exchange activity.

For risk-bound accounts, the pinned portfolio policy, closing worst-case
exposure, independent per-asset peaks and peak weighted exposure include
pending gross receipts, with no pending spend netting. These are accepted
state peaks (not attempted breach magnitudes) at fixed policy weights;
they are not live mark-to-market values. An unbound account has no
exposure report, rather than an invented zero-risk conclusion.

## Authoritative OMS execution journal

`OrderStore::post_trade_execution_report()` adds a separate read-only view of
the persisted `orders` and `fills` tables. It reads one PostgreSQL
`REPEATABLE READ READ ONLY` snapshot and hashes the ordered, serialized order
and fill rows together with the connected database/schema identity. The report
is schema-wide because the current OMS order/fill schema has no account key;
it must not be labelled or treated as an account-specific statement. Use the
account-capital report above for its explicitly selected account scope.

The execution report includes order/fill counts, status and submission-state
counts, working orders, persisted reservation-breach orders, unresolved
submission outcomes, filled quantity by exact symbol and side, fees by native
fee asset, persisted reservation-breach evidence (native bounds, fee
reservation metadata, parent allocation and linked fill IDs), deterministic
exceptions and a journal SHA-256. It checks each order's cumulative filled
quantity against its authoritative fill rows,
order/fill symbol/venue/side identity, duplicate exchange trade identity,
positive price/quantity and nonnegative fee, missing fee asset for a positive
fee, order/fill chronology, EMS parent/dispatch identity and persisted
reservation breach flags. Any exception makes `reconciled=false`; no row is
silently omitted to manufacture a passing total.

No quote currency is inferred from a symbol and no notional, FX conversion,
account attribution or mark-to-market value is synthesized. Fees remain grouped
by the exact native fee asset; executed quantities remain grouped by symbol and
side. The legacy order/fill tables do not persist pre-trade risk rejection
reasons, so the report does not invent those reasons. It reports the retained
reservation breach flag together with the exact persisted reservation metadata
and linked fill identities; it does not invent a breach cause where the
persisted record does not establish one. Risk-policy refusals in the separate
capital journal remain distinct from exchange execution evidence.

The complete snapshot is bounded to 10,000 orders, 50,000 fills and 64 MiB of
variable text. A larger schema refuses rather than returning a partial report.
The report is deterministic for an unchanged snapshot; its digest is an
integrity commitment, not a signature or proof of exchange completeness. It
performs no writes, migrations, exchange requests, account repairs or trading
commands.

Execution report schema version 2 also includes immutable
`oms_pre_trade_risk_refusals` evidence. When a configured `CompositeRiskChecker`
refuses an intent, OMS writes the exact order-intent fields and every typed
violation's stable local code plus its original `Display` detail before
returning `RiskCheckFailed`. If that audit write fails, submission fails closed
and no gateway request is made. The report reads these rows in the same
repeatable-read snapshot, validates the known code set and size bounds, and
binds the exact refusal rows into its journal digest. Refusals are separately
counted evidence; they do not make an otherwise consistent order/fill report
unreconciled, and they are not counted as submitted orders.

The refusal journal covers only failures returned by the configured
pre-trade risk checker. It does not yet capture every earlier managed-inventory
or health refusal, raw exchange rejection text, or operator-authored reasons.
It remains schema-wide because the OMS order/fill model has no account key.
Migration 2 adds this table without changing the immutable version-1 baseline.

Unit coverage:

```sh
cargo test --locked -p apexes-oms execution_report --lib
```

The PostgreSQL-backed integration case is part of
`tests/post_trade_report.rs` and is run with the existing disposable database
qualification command. It verifies the schema-wide snapshot, native fee and
quantity totals, persisted reservation breach, unresolved submission,
deterministic digest and cleanup of its unique fixture rows.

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

Remaining scope: independent external venue reconciliation, time-window
reporting, historical market marks, managed-inventory/health refusal evidence,
raw exchange rejection text, independent report signing, and regulatory
policy/report delivery. The capital-ledger and OMS risk-refusal codes are local
classifications, not substitutes for raw external reasons. No regulatory
conclusion is asserted.
The authoritative feature row remains unchanged until full qualification.

## Portable offline audit evidence

`AccountCapitalStore::export_post_trade_evidence` captures a verified bounded
account journal under the same row lock as the existing report. The export
contains the exact stored genesis, closing state, ordered raw commands and
outcomes. Retain its returned `JournalSelection` (account, head sequence and
journal digest) independently of the candidate evidence. Use `encode` with
that selection to serialize the bundle; `decode` and `verify` reconstruct the
report without connecting to a database or exchange.

```sh
cargo run --locked -p apexes-oms --bin verify-post-trade-evidence -- \
  selected-journal.json evidence.json
```

The verifier requires a matching independently selected account, sequence
and digest, validates genesis, contiguous ordinals, distinct nonnil operation
IDs, every command outcome and the reconstructed closing state. It reuses the
same pure report builder as database reporting. Limits are 10,000 operations,
64 MiB combined raw state and journal content, 128 MiB encoded evidence and
4 KiB CLI selection. A refusal produces no success report. The evidence may
contain confidential financial records and must be transferred securely.
This is integrity evidence for the selected cooperating-account prefix, not an
exchange signature, completeness or freshness attestation, legal compliance
certification or authorization to restore or trade. No production account
admission, dispatch or recovery behavior is enabled by this export.

2026-12-03: 47 OMS unit tests passed (23 service-dependent tests ignored),
plus the PostgreSQL post-trade report integration tests on a disposable
socket-only qualification cluster. Tests cover replay agreement with the
stored report, offline CLI verification, exact selection refusal, malformed
or incomplete evidence and tampering. Strict all-target OMS Clippy passed.
Independent live exchange reconciliation remains outstanding.


2026-12-05: added `OrderStore::post_trade_execution_report()` for a bounded,
schema-wide, repeatable-read snapshot of the authoritative OMS `orders` and
`fills` tables. It reconciles per-order filled quantities and persisted
submission/reservation state, preserves native fee and symbol/side quantity
totals, returns linked reservation-breach evidence and deterministic
exceptions, and refuses overflow or oversized snapshots. It deliberately
does not claim account scope because legacy OMS order/fill rows have no account
key, nor does it infer quote currency or missing pre-trade rejection reasons.
Six new pure report tests and the full 64-test OMS unit suite passed locally.
All three PostgreSQL post-trade integration tests, including the new OMS
execution-journal report case, also passed against a fresh local PostgreSQL 16
socket-only qualification cluster using the same serial `--include-ignored`
command used by CI.


2026-12-05: capital-ledger report schema version 2 now includes deterministic
refusal reason codes for refused journal operations. Codes are produced by the
same pure state transition used for journal replay, so offline evidence
verification and database-backed reporting agree without changing the stored
command/outcome journal format. The replay-bound internal export verifier
validates the codes and adds them to the v2 `exceptions.csv` output while
preserving the v1 export format. The report explicitly distinguishes these
local replay classifications from exchange rejection reasons and unrecorded
operator explanations.


2026-12-06: OMS execution report schema version 2 adds a bounded, append-only
pre-trade risk-refusal journal. Configured risk-checker refusals persist the
exact order intent and all stable violation codes/details before returning;
audit persistence failure blocks submission. The repeatable-read report
includes and hashes these rows separately from submitted orders/fills. The
additive OMS migration preserves the immutable version-1 baseline.

## Recorded UTC activity windows

`OrderStore::post_trade_execution_window(ExecutionWindow::new(start, end)?)`
returns a separate schema-version-1 JSON-compatible report of persisted
OMS activity in a half-open UTC interval `[start, end)`. Invalid or
reversed intervals refuse. The full existing bounded repeatable-read
snapshot is acquired once and reconciled before projection; its existing
schema-version-2 journal digest, row counts and reconciliation status are
retained unchanged. There is no partial database scan or second read that
could mix snapshots.

Order creation, fill occurrence and risk refusal use their respective
recorded timestamps. A fill of an order created before the interval is
included, while an order's later state is never interpreted as historical
state at the end of the interval. Selected identifiers permit tracing the
activity to its original journal. Quantities are grouped by exact venue,
asset class, symbol and side; fees are grouped by native asset. No quote
currency, multiplier, exchange statement, FX rate or account is inferred.
The array encoding preserves composite identities without lossy JSON keys.
Refusal counts count distinct refused intents per code, not repeated
violations inside one intent.

Current snapshot exceptions and reservation breach evidence are retained
even if they refer to orders outside the selected interval. These do not
assert a breach timestamp. A structural or accounting inconsistency anywhere
in the snapshot suppresses all monetary/quantity aggregates rather than
silently excluding corrupt rows; the selected identifiers and current
exceptions remain available. Reservation breach, unresolved submission and
working-order missing exchange identity warnings alone do not suppress
observed fill totals. Their presence still makes snapshot reconciliation
false. Empty selected activity is not a missing or failed snapshot.

Reports are descriptive local evidence, not legal compliance findings,
account attribution, historical balances or proof of venue completeness.
An old interval can change when later reconciliation modifies the current
journal. The source digest binds the entire current snapshot, not a signed
historical statement. Retain sensitive reports privately. No execution,
repair, migration or exchange request occurs through this method.

Run `cargo test --locked -p apexes-oms --lib execution_window` for boundary,
cross-window fills, product partition, native assets, JSON roundtrip,
refusal counting, corruption, duplicate trade and digest tests. The existing
ignored PostgreSQL post-trade integration fixture also exercises the new
API and snapshot equality.

### Restricted standalone export

The `export-execution-report` executable produces the complete or windowed
execution report without constructing a writable OrderStore or running
migrations. Provision a separate database login with effective SELECT
privileges on the three journal tables and USAGE on the intended schema.
It must have no table or column mutation privileges, table-owner membership,
schema CREATE privilege, superuser, role/database creation, replication or
BYPASSRLS privilege. The reader refuses inherited/partitioned, RLS-enabled,
missing or differently resolved relations. Provision these grants through
the existing trusted database administration process.

Select the connected database identity independently, for the exact report
login and intended server/schema/search path, using
`OrderStore::inspect_connected_database`. Do not automatically derive a new
expected identity from the export destination on each run. This identity
is a route/catalog check, not a cryptographic attestation of a physical
database. The reader verifies it in the same repeatable-read read-only
transaction as the report query. Query and lock timeouts are 30 and 5
seconds respectively.

Provide a regular JSON selection file (maximum 4096 bytes), for example:

```json
{
  "schema_version": 1,
  "database_identity_sha256": "<independently selected lowercase SHA-256>",
  "window": {
    "start_inclusive": "2026-12-07T00:00:00Z",
    "end_exclusive": "2026-12-08T00:00:00Z"
  }
}
```

Omit the window for a complete report. Optionally specify
`expected_journal_sha256` to refuse any change from an independently
retained complete-snapshot digest. Unknown fields and unsupported schema
versions refuse. Supply the report login URL securely through
`APEXES_EXECUTION_REPORT_POSTGRES_URL`; the executable does not print it.
For example, with the environment already provisioned:

```sh
umask 077
export-execution-report selection.json > report.json
```

The version-1 export envelope retains the selected database identity and
tagged complete/window report. Exit 0 means the selected snapshot
reconciled; exit 2 emits the selected report with exceptions; exit 1
means admission, query, selection or output failed. Do not consume
partial stdout on exit 1. Preserve sensitive reports privately. This is
local journal evidence rather than account attribution, exchange
reconciliation or regulatory certification. Independent report signing
and external reconciliation remain separate.

The restricted-reader integration creates a dedicated login and tests grant
revocation and RLS. Run it in a disposable private socket-only cluster via
`python3 -B scripts/qualify_execution_report_export.py --pg-bindir "$(pg_config --bindir)"`
as an unprivileged user. CI runs this test in that isolated step rather than
against the shared service used by the ordinary OMS test suite.

### Independently signed export retention

`scripts/attest_execution_export.py` prepares a domain-separated Ed25519
signature message over the exact selection and restricted export bytes.
The verifier requires independently pinned selection/report SHA-256 values
and a pinned signer public-key fingerprint (SHA-256 of DER SubjectPublicKeyInfo).
It checks the supported envelope and producer versions, database identity,
complete/window selection, nanosecond-precise interval, expected journal
digest (if specified), report counts and reported reconciliation status.
Both reconciled and exception reports can be retained: the latter explicitly
record reported exit code 2 rather than claiming a successful reconciliation.
The reported exit status is derived from the retained report, not an
independent observation of the original process exit.

Example with trusted digests supplied through environment variables and
a separately controlled Ed25519 signing key:

```sh
umask 077
python3 scripts/attest_execution_export.py prepare \
  --selection selection.json --selection-sha256 "$SELECTION_SHA256" \
  --report report.json --report-sha256 "$REPORT_SHA256" \
  --output message.bin
# Review the prepared statement before signing on the independent signer.
openssl pkeyutl -sign -inkey signer-private.pem -rawin \
  -in message.bin -out signature.bin
python3 scripts/attest_execution_export.py verify \
  --selection selection.json --selection-sha256 "$SELECTION_SHA256" \
  --report report.json --report-sha256 "$REPORT_SHA256" \
  --public-key signer-public.pem --signature signature.bin \
  --signer-key-sha256 "$SIGNER_SPKI_SHA256" --output receipt.json
```

The private key is never read by the attestation tool. A verification
receipt records the exact signed message digest, signer fingerprint,
signature digest and selected report metadata. Existing outputs cannot be
overwritten; symlinks, hardlinked inputs and changed input identities are
refused. The selection is bounded to 4096 bytes, the report to 64 MiB.
Exact byte changes (including formatting) invalidate the signature.
Retain the selection, report, trusted fingerprint, signature and receipt
in an independently controlled private evidence store. No upload or
external durability claim is made. The signer attests the retained bytes,
not source authenticity, complete account/venue reconciliation, financial
accuracy, or regulatory certification. In particular, this tool does not
recompute the journal from database rows or validate every nested report
field; the export's reconciliation decision remains a producer assertion.
The dedicated PostgreSQL integration tests feed actual complete, windowed
and exception export bytes to the attestation preparation command.

Complete report producer schema version 3 replaces the composite-key quantity
map's invalid JSON object encoding with a sorted array of
`{"symbol":"BTCUSDT","side":"Buy","quantity":"2"}` entries. The native
Rust map remains unchanged. Duplicate entries refuse on decoding.
Version 2 complete reports with nonempty fill quantities could not serialize
successfully; old empty version-2 reports must be re-exported rather than
silently interpreted as version 3. The underlying v2 journal digest algorithm,
restricted export envelope version 1 and window producer version 1 remain
unchanged.

### Independently retained Spot trade aggregate comparison

`scripts/review_spot_trade_aggregates.py` compares a selected restricted
window export with separately retained Binance Spot `/api/v3/myTrades`
response arrays. It performs no API requests, database mutations or order
operations. Supply a trusted account-scope digest, an independently selected
database and journal, and the entire intended symbol list. The OMS schema
must represent that single account's corresponding activity; the reviewer
must establish this externally because the report is schema-wide.

Prepare a manifest with exactly these fields (digest placeholders below
stand for independently pinned lowercase SHA-256 values):

```json
{
  "schema_version": 1,
  "kind": "binance_spot_mytrades_selection",
  "account_scope_sha256": "<account scope digest>",
  "database_identity_sha256": "<database identity digest>",
  "journal_sha256": "<complete journal digest>",
  "report_sha256": "<exact report file digest>",
  "selection_sha256": "<exact selection file digest>",
  "window": {
    "start_inclusive": "2026-12-07T00:00:00Z",
    "end_exclusive": "2026-12-07T00:00:01Z"
  },
  "captures": [
    {
      "symbol": "BTCUSDT",
      "endpoint": "/api/v3/myTrades",
      "start_time_ms": 1796601600000,
      "end_time_ms_inclusive": 1796601600999,
      "limit": 1000,
      "response_sha256": "<exact raw response digest>"
    }
  ]
}
```

Store each unmodified response array as `<SYMBOL>.json` in a private
capture directory. Use a query with the exact selected symbol, inclusive
start and end milliseconds, and limit 1000; the inclusive end equals
the OMS exclusive end minus one millisecond. Do not use a query with
additional filters or combine pages. The supported interval is at most
24 hours, with millisecond-aligned boundaries. A response containing
1000 rows refuses: split the review into smaller independently exported
and captured intervals rather than assuming completeness. A non-saturated
response is still not proof of complete venue history. Do not omit inactive
symbols that belong to the selected account scope. The tool admits at most
64 symbols and 2 MiB of response bytes per symbol.

```sh
umask 077
python3 scripts/review_spot_trade_aggregates.py \
  --selection selection.json --selection-sha256 "$SELECTION_SHA256" \
  --report report.json --report-sha256 "$REPORT_SHA256" \
  --manifest captures.json --manifest-sha256 "$MANIFEST_SHA256" \
  --capture-dir /trusted/spot-trades --output aggregate-review.json
```

The command validates the existing export producer schema, exact selected
window, complete-snapshot journal digest, raw response digests, unique
trade IDs within each symbol and exact native decimal inputs. It refuses
non-Spot or unselected OMS instruments, unavailable amounts, inconsistent
fill counts and duplicate local fill IDs. Both sides are compared by
symbol, fill/trade count and base quantity; fees are compared by native
asset, excluding zero amounts. Integer fixed-point arithmetic avoids
rounding even when summing multiple rows. Differences use OMS minus venue.
The private exclusive receipt includes each selected response digest,
row count, exact totals and deltas, and the original report's warning
status. Exit 0 denotes matching selected aggregates with a reconciled
local snapshot; exit 2 denotes a difference or local snapshot warning;
exit 1 refuses admission or output and creates no successful receipt.

This is **aggregate comparison, not per-trade reconciliation**. Matching
totals cannot detect every offsetting discrepancy or establish that the
reported database and supplied venue account correspond, that the query
metadata is authentic, or that all exchange fills were captured. These
properties, independent external custody and regulatory acceptance remain
unverified. The receipt explicitly reports them as false. The command
requires real separately acquired responses for operational use; local
tests exercise controlled wire-format fixtures and do not qualify a
real venue account.

### Exact retained Spot trade comparison

Once the restricted trade-evidence exporter is installed, retain the
original window report and the opt-in trade-evidence envelope produced
from the same independently selected journal digest:

```sh
umask 077
export-execution-report selection.json > report.json
export-execution-report --trade-evidence selection.json > trade-evidence.json
```

Use only successful complete outputs (exit 0 or the documented warning
exit 2); discard incomplete outputs. The selection must include the
exact full-journal SHA-256. Independently retain and pin both files, the
selection, the capture manifest, and each separately acquired response.
The existing aggregate capture-manifest format and query constraints
apply unchanged.

```sh
python3 scripts/review_spot_trade_identities.py \
  --selection selection.json --selection-sha256 "$SELECTION_SHA256" \
  --report report.json --report-sha256 "$REPORT_SHA256" \
  --trade-evidence trade-evidence.json --trade-evidence-sha256 "$TRADE_EVIDENCE_SHA256" \
  --manifest captures.json --manifest-sha256 "$MANIFEST_SHA256" \
  --capture-dir /trusted/spot-trades --output identity-review.json
```

The embedded report must equal the independently pinned original JSON,
with no type coercion. The tool admits only the version-1 trade-evidence
envelope, recomputes the exact local per-symbol/side quantity and count,
native fee totals and sorted fill and filled-order identity sets, and
refuses ambiguous local/exchange order mappings. It requires canonical
nonnegative decimal exchange IDs and exact millisecond-aligned fill
timestamps; it does not round timestamps or infer identities. The
entire local and venue evidence must be within the selected Spot scope.
All admission checks of the aggregate comparison (including response
digest, duplicate trade ID and saturated page refusal) still apply.

Trade keys are the symbol and exchange trade ID. Each matched key must
have identical exchange order ID, side, native price, quantity, fee,
fee asset and fill timestamp. Decimal values are compared as exact
fixed-point amounts; the asset of an exactly zero fee is ignored, as it
has no economic amount. The receipt lists missing local and venue
identities separately, and individual field differences for changed
trades. This detects offsetting discrepancies which could pass aggregate
review. Ordering is deterministic by symbol and numeric trade ID.
The local evidence file is bounded to 64 MiB and 50,000 trades.

Exit 0 means all selected retained trades match and the local report
indicates reconciliation; exit 2 records discrepancies or the original
local warning; exit 1 refuses admission or output. Output is private
and exclusive. No live APIs, orders, database writes or credentials are
involved. An empty selected window can match but establishes no source
coverage. Neither the report nor this comparison establishes that the
database belongs to the declared exchange account, that responses were
authentically collected, or that every trade was captured. Those
properties, actual venue qualification, and regulatory acceptance remain
explicitly false in the receipt.

The comparator tests use controlled wire-shaped fixtures. The producer's
private PostgreSQL test independently checks its real export path; a
combined producer-to-comparator and actual authenticated account
qualification remain required before operational sign-off.

### Read-only acquisition of selected Spot responses

The optional `scripts/capture_spot_trade_history.py` command acquires the
raw response arrays for the existing offline aggregate reviewer. It supports
HMAC and explicitly pinned Ed25519 SSH-agent signing, but not RSA. Use a
separate read-only Binance API key, with trading and withdrawal permissions
disabled. For configuration version 1, provision its API key and HMAC
secret through the protected process environment as `APEXES_SPOT_CAPTURE_API_KEY` and
`APEXES_SPOT_CAPTURE_HMAC_SECRET`. The command cannot verify permission
restrictions remotely. It never sends an order, uses only GET
`/api/v3/time` and GET `/api/v3/myTrades`, and does not retry failed
requests. TLS verification uses the system trust store; redirects and
environment proxies are disabled. The explicitly selected network is
`mainnet` (api.binance.com) or `testnet` (testnet.binance.vision).

Prepare a private configuration with these exact fields:

```json
{
  "schema_version": 1,
  "network": "testnet",
  "account_scope_sha256": "<independently selected account scope digest>",
  "api_key_sha256": "<network-bound API key fingerprint>",
  "symbols": ["BTCUSDT", "ETHUSDT"],
  "window": {
    "start_inclusive": "2026-12-07T00:00:00Z",
    "end_exclusive": "2026-12-07T00:00:01Z"
  }
}
```

The key fingerprint is SHA-256 of the bytes
`apexes-spot-capture-api-key-v1\0` followed by the network's ASCII
name, another NUL, and the API key's ASCII bytes. Compute and pin it
through trusted credential provisioning; do not place secrets in
configuration files or shell arguments. The fingerprint identifies the
selected credential, not a verified venue account. Symbols must be
sorted, unique and cover the intended account scope. The separately
pinned report and selection must identify the same closed millisecond
window and exact full journal digest; the selected symbols must cover
the report's Spot fills. Use no more than 64 symbols.

```sh
umask 077
python3 scripts/capture_spot_trade_history.py \
  --selection selection.json --selection-sha256 "$SELECTION_SHA256" \
  --report report.json --report-sha256 "$REPORT_SHA256" \
  --config capture-config.json --config-sha256 "$CONFIG_SHA256" \
  --output-dir /trusted/private/new-capture
```

The output parent must be private and owned by the caller. The output
directory must not exist. Every query uses the venue clock (refusing slow
clock responses and unclosed intervals), a 5000 ms receive window, the
exact selected symbol and inclusive start/end milliseconds, and limit
1000. A saturated, malformed or inconsistent response refuses the whole
capture. Original response bytes are retained without normalization.
The private exclusive output contains per-symbol JSON responses and
`capture-receipt.json`; `manifest.json` is written last. An interrupted
directory without the final manifest is not a successful capture.
Exit 0 denotes capture completion; exit 1 refuses capture or publication.
Do not use incomplete output. The receipt binds the capture configuration,
credential fingerprint, selected network and manifest digest, but does
not establish account mapping, independent source authenticity or venue
coverage. Independently retain and pin the results before review.

Tests use controlled response fixtures and validate actual HMAC query
construction, refusal boundaries, and interoperability with the aggregate
reviewer. No authenticated real account was queried during development.


#### Version 2: pinned Ed25519 SSH-agent signing

For a separately provisioned Ed25519 read-only API key, use the same
configuration fields with `schema_version: 2`, adding exactly
`"signing": "ed25519_agent"` and `"agent_key_sha256": "<SPKI digest>"`.
The API-key fingerprint remains network-bound and has the same format
as version 1. The agent key fingerprint is the lowercase SHA-256 digest
of the DER SubjectPublicKeyInfo encoding of the Ed25519 public key.
It is not the OpenSSH displayed fingerprint of the SSH public-key blob.

Select the public key through trusted credential provisioning. For example,
given its independently selected public PEM file:

```sh
openssl pkey -pubin -in capture-public.pem -outform DER | openssl dgst -sha256
```

Set `APEXES_SPOT_CAPTURE_API_KEY` and
`APEXES_SPOT_CAPTURE_AGENT_SOCKET` through the protected process
environment. Do not set the HMAC secret in this mode. The socket must
be an absolute path to a caller-owned Unix-domain socket with private
permissions inside a private caller-owned directory. Keep its ancestors
trusted. A symlink at the socket or its immediate parent is refused.
The capture command never defaults to `SSH_AUTH_SOCK` and never
searches by key comment. It requires exactly one agent identity matching
the selected Ed25519 public-key digest; the socket inode identity is
checked again when connecting. It does not add, remove, unlock, restart
or otherwise manage the configured agent.

For each symbol, the command uses the exact admitted read-only GET
query, requests an Ed25519 signature with flags zero, checks the
bounded agent response, verifies the raw 64-byte signature locally
using OpenSSL, and transmits its percent-encoded Base64 representation.
No private-key bytes are requested from the agent. The clock query
and signature have bounded elapsed-time budgets; a slow or interactive
agent approval may exceed the signing budget and refuse capture.
There is no fallback to HMAC or a different agent key and no automatic
retry. The existing raw response manifest is unchanged and remains
readable by both offline comparison commands. The separate version-2
capture receipt adds the signing method and selected agent public-key
fingerprint, never the socket path, credential or signature.

Tests run a disposable real OpenSSH agent with ephemeral Ed25519 keys,
verify signed query bytes and URL encoding, and exercise the full
capture-to-aggregate-review path with controlled exchange responses.
Malformed frames, ambiguous identities, invalid signatures, key removal,
incorrect configuration and socket permissions refuse. The HMAC
configuration remains supported. This does not qualify a real exchange
account, its permissions or independent custody, and no actual configured
agent or account is accessed during tests.

### Detached attestation for submission refusal evidence

The complete restricted `export-execution-report --submission-refusals`
envelope has its own detached Ed25519 attestation domain. The ordinary
execution-report signature covers only the original embedded report
format, not this additional rejected-order projection.

Retain the exact selection file (complete scope, mandatory expected
journal digest), exact refusal export, and independently established
SHA-256 pins. The attestation utility refuses window selection,
unknown schemas, inconsistent order status totals, missing or duplicate
rejected orders, noncanonical or out-of-order UUIDs, invalid instrument
identities, inconsistent timestamps, and partial or contradictory
refusal provenance. It preserves legacy unknown provenance as
`unclassified`, never upgrading it into a confirmed gateway refusal.
Known local refusals have no gateway digest, and known definite gateway
refusals require the exact retained lowercase SHA-256 commitment.
The verifier computes classification totals from the admitted rows,
not from an external summary. There is a 64 MiB evidence limit and
a separate 100,000 rejected-row limit.

Prepare the domain-separated message, review its entire statement and
independently selected evidence, then sign using the authorized
custodian's Ed25519 key in the approved custody environment:

```sh
umask 077
python3 scripts/attest_submission_refusals.py prepare \
  --selection selection.json --selection-sha256 "$SELECTION_PIN" \
  --evidence submission-refusals.json --evidence-sha256 "$EVIDENCE_PIN" \
  --output refusal-message.bin

openssl pkeyutl -sign -rawin -inkey custodian.key \
  -in refusal-message.bin -out refusal-signature.bin
```

The signing command is an example for a separately authorized signer;
the Python utility never opens private keys. Verify the detached
signature with an independently pinned SHA-256 fingerprint of the
Ed25519 public key's DER SubjectPublicKeyInfo:

```sh
python3 scripts/attest_submission_refusals.py verify \
  --selection selection.json --selection-sha256 "$SELECTION_PIN" \
  --evidence submission-refusals.json --evidence-sha256 "$EVIDENCE_PIN" \
  --public-key custodian.pem --signer-key-sha256 "$SIGNER_PIN" \
  --signature refusal-signature.bin --output refusal-verification.json
```

Both commands return zero on successful preparation/verification and
one on refusal. The signed statement independently records the
producer's reported exit code (0 reconciled, 2 exceptions) and does
not turn an exception report into a reconciled one. The outer evidence
digest binds every original byte, including whitespace; the separate
embedded-report digest is derived from its canonical representation
and is not a claim about a separately acquired report file. Output
files are created exclusively with private permissions. Verification
reconstructs the statement from the selected bytes; it does not trust
a caller-provided message or verification receipt.

Retain the selection, evidence, detached signature, public key,
trusted pins, and verification receipt under independent durable
custody. Reverify on retrieval. A receipt is not itself a retention
policy, object-lock proof or timestamp authority. The signature
establishes only that the pinned signer signed the exact admitted
statement and evidence digest. It neither independently replays the
database nor proves complete projection membership, the preimage
of a gateway reason commitment, authenticated exchange rejection,
regulatory certification or execution authorization. Actual independent
archive deployment and raw venue-source reconciliation remain open.

The qualification suite exercises real disposable Ed25519 keys,
malformed projections and changed evidence. The restricted PostgreSQL
export integration also prepares and verifies the exact actual producer
bytes, including unknown and local refusal rows, using disposable keys.

The [exact-version S3 refusal retention workflow](superpowers/specs/2026-12-08-apexes-refusal-object-retention.md)
retains the independently selected signed preimages through conditional
COMPLIANCE creation and verifies an independently pinned immutable version
on retrieval. Provider-reported retention is not independent custody attestation.

For busy Spot symbols, the capture configuration can explicitly set
`"partition_saturated_pages": true` to enable
[bounded partitioned capture](superpowers/specs/2026-12-08-apexes-spot-partitioned-capture.md).
The independently pinned schema-v2 manifest covers the same exact OMS
window using disjoint subintervals and exact raw response digests.
Legacy single-page capture remains the default. Unsplittable saturation,
budget exhaustion or inconsistent observations refuse the capture;
neither partition coverage nor a matching review proves venue completeness.

### Exact-version retention for signed Spot trade reviews

The offline review attestation can be retained with every selected
preimage and all selected raw response pages, including schema-v2
partitioned captures, using scripts/retain_spot_trade_review.py.
Use only an explicitly authorized destination with Object Lock and
versioning enabled and independently reviewed credentials and TLS trust.
The combined decoded preimage budget is 70 MiB; the canonical archive
limit is 96 MiB. Individual source and review bounds still apply.
The archive uses its own content-addressed namespace and refuses missing,
extra, altered or misnamed selected pages. It reconstructs the full
comparison and verifies the detached Ed25519 signature before writing.

Example invocation (all pins must be independently selected):

    python3 scripts/retain_spot_trade_review.py \
      --endpoint "$ENDPOINT" --region "$REGION" --bucket "$BUCKET" \
      --namespace "$NAMESPACE" --retain-until "$UTC_DEADLINE" \
      --credentials-file s3-credentials.json --receipt retained.json \
      --selection-sha256 "$SELECTION_PIN" --report-sha256 "$REPORT_PIN" \
      --trade-evidence-sha256 "$TRADE_PIN" --manifest-sha256 "$MANIFEST_PIN" \
      --review-sha256 "$REVIEW_PIN" --signer-key-sha256 "$SIGNER_PIN" \
      archive --selection selection.json --report report.json \
      --trade-evidence trade-evidence.json --manifest manifest.json \
      --review review.json --capture-dir captures \
      --public-key reviewer.pem --signature signature.bin

With the same independently selected pins, destination and minimum
future retention deadline, a receiver can use a separate read-only
credential identity and a fresh receipt path. Replace the archive
subcommand and its arguments with:

    retrieve --archive-sha256 "$ARCHIVE_PIN" --version-id "$VERSION"

The receiver needs neither source files nor private key. It verifies
the exact immutable version, COMPLIANCE retention, archive bytes,
replayed comparison and signature again. Conditional creation does not
overwrite an existing object; a collision succeeds only if the bytes
and retention agree. A failed verification may leave a retained object,
but issues no success receipt. Preserve the version ID and archive pin
independently. These receipts preserve mismatches and OMS exception
counts and are not external source authentication, independent custody,
venue completeness, regulatory certification or production approval.
No external destination was accessed during the qualification tests.

### Exact-version retention for signed restricted execution exports

The ordinary complete or recorded-window execution export now supports
independently selected immutable retention via
scripts/retain_execution_export.py. Unlike the detached attestation
alone, retention requires the exact selection to include a non-null
expected_journal_sha256. Select this snapshot commitment, exact selection
and report digests, and the reviewer's Ed25519 public-key fingerprint
through independent trusted channels. Use the preceding ordinary
attestation preparation and verification workflow; refusal and Spot
comparison signatures have separate domains and cannot substitute.

The archive contains the original selection and report bytes, the
public key, and detached signature; no private key is accepted.
The 4 KiB selection, 64 MiB report and 96 MiB canonical archive bounds
apply. The private receipt binds database identity, selected journal,
complete/window producer kind and version, exact nanosecond window,
snapshot counts, signature, signed-message digest, archive digest,
destination and exact version. Exception exports retain reported exit
code 2 and never become a reconciled result through retention.

Use only an approved destination, independently reviewed credentials
and TLS trust. Creation is conditional, content-addressed and
COMPLIANCE-locked. The client requires bucket versioning and Object Lock
before the write, then rechecks the exact version and retention, digest,
signature, and all selected source bytes. A conditional collision is
accepted only for identical bytes with sufficient retention.

    python3 scripts/retain_execution_export.py \
      --endpoint "$ENDPOINT" --region "$REGION" --bucket "$BUCKET" \
      --namespace "$NAMESPACE" --retain-until "$UTC_DEADLINE" \
      --credentials-file s3-credentials.json --receipt retained.json \
      --selection-sha256 "$SELECTION_PIN" --report-sha256 "$REPORT_PIN" \
      --signer-key-sha256 "$SIGNER_PIN" archive \
      --selection selection.json --report report.json \
      --public-key signer.pem --signature signature.bin

With the same independent pins and destination, a read-only receiver
can use its own credential identity, receipt path, and minimum future
retention deadline. Replace the archive subcommand and its arguments
with:

    retrieve --archive-sha256 "$ARCHIVE_PIN" --version-id "$VERSION"

No original files or signing key are required. Retain the archive and
version pins independently from the provider; retrieval does not use
the latest unpinned object version. Expired or insufficient retention,
missing or wrong versions, invalid signatures, noncanonical archives,
changed source bytes and mismatched pins refuse. A failed readback can
leave a locked object, but no success receipt is issued.

Verification proves consistency with the selected signed bytes and
provider-reported retention only, not independent custody, database
replay, exchange reconciliation, financial accuracy or authorization.
The tests exercise real disposable Ed25519 signatures and local
HTTPS/SigV4 S3 requests, not a production bucket or account.

### Review a signed complete export and its window partition

`scripts/review_execution_windows.py` checks one independently selected
complete restricted export and an ordered series of 1–32 signed window exports
from the **same** journal snapshot. Obtain each export and detached signature
using the existing restricted export and attestation workflow. The reviewer
must select the journal, signer, complete and window preimages, and intended
half-open coverage interval independently of the archive being reviewed.

Place the manifest, exact selection/report/signature files and public key in
one controlled directory. Each file reference is an object with a simple
relative leaf name and the exact SHA-256 of its bytes:
`{"name":"complete-report.json","sha256":"<64 lowercase hex digits>"}`.
The manifest has precisely these fields:

- `schema_version`: 1.
- `database_identity_sha256`, `journal_sha256`, `signer_key_sha256`:
  independently selected database identity, journal digest and Ed25519
  public key DER fingerprint.
- `public_key`: file reference for the selected PEM public key.
- `coverage`: the selected `start_inclusive` and `end_exclusive` RFC3339
  timestamps (up to nanosecond precision).
- `complete`: an object containing `selection`, `report` and `signature`
  file references for the complete export.
- `windows`: ordered array of objects with the same three file references,
  each selecting its own half-open interval and the independent journal digest.

Run the reviewer with a separately retained exact manifest SHA-256:

```sh
python3 scripts/review_execution_windows.py \
  --manifest /private/review/manifest.json \
  --manifest-sha256 "$SELECTED_MANIFEST_SHA256" \
  --output /private/review/partition-receipt.json
```

The reviewer authenticates every export, refuses gaps, overlap, duplicate
activity IDs and inconsistent snapshots, and compares unique created-order,
fill and refusal inventories to complete snapshot counts. Refusal rows must
match the complete snapshot and occur inside the selected window; repeated
codes within one refusal count once. When the producer permits native
amounts, the reviewer checks window fill counts and reconciles exact decimal
quantities (collapsed only to the complete report's symbol/side keys) and
native fee assets. Structural exceptions require all window amounts to remain
suppressed; reservation/submission warnings alone do not suppress them.
Filled order identities may recur across windows.

A private receipt (exclusive creation) records the selected hashes, coverage,
counts, signatures and whether amount totals matched. Exit 0 indicates a
consistent reconciled snapshot; exit 2 indicates a consistent partition with
reported snapshot exceptions; exit 1 refuses review without publishing a
receipt. The verifier bounds cumulative report bytes and inventory sizes.
The receipt does not prove order/fill membership beyond the reported counts
and identities, reconstruct the journal, authenticate exchange observations,
prove upstream completeness or certify regulatory compliance. It is not
permission to trade or deploy.

### Recompute a signed export against a restricted PostgreSQL snapshot

The offline signature and partition reviewers cannot establish that the
reported values actually match a local journal. On Linux, an authorized
operator may use `scripts/replay_execution_export.py` with the independently
selected native `export-execution-report` executable to obtain a new restricted
report and compare it to a previously signed complete or window export.

Use a separately trusted build of the exporter; record its SHA-256 through an
independent build/release process, not from the untrusted evidence directory.
Copy the executable into a controlled location (a singly linked regular
executable owned by the operator or root, without group/other write or set-ID
bits). The reviewer hashes the selected file and executes a sealed Linux
memfd copy of the exact selected bytes. Linux procfs and executable memfd
support are required; there is no less secure path-based fallback. Protect
the host, interpreter/runtime libraries, input directory and operator
environment separately. A digest pin is not proof of build provenance or a
sandbox for arbitrary executables.

Provide the existing restricted read-only PostgreSQL URL through
`APEXES_EXECUTION_REPORT_POSTGRES_URL` in the operator environment. Use a
separately authorized read-only principal and the correct database/schema
identity, preferably on an isolated restored copy of the selected snapshot.
The original selection must contain the independently known journal digest.
If the database has changed since the signed snapshot, replay must refuse;
do not replace the pin to make it pass.

```sh
python3 scripts/replay_execution_export.py \
  --selection /private/review/selection.json \
  --selection-sha256 "$SELECTED_SELECTION_SHA256" \
  --report /private/review/report.json \
  --report-sha256 "$SELECTED_REPORT_SHA256" \
  --public-key /private/review/signer.pem \
  --signature /private/review/signature.bin \
  --signer-key-sha256 "$SELECTED_SIGNER_SHA256" \
  --exporter /private/bin/export-execution-report \
  --exporter-sha256 "$SELECTED_EXPORTER_SHA256" \
  --output /private/review/replay-receipt.json
```

Signature and selection admission precede subprocess execution. The original
selection is passed through an exact private temporary copy. The exporter
receives only the restricted database URL, fixed PATH and locale; unrelated
credentials and PostgreSQL environment defaults are not inherited. Runtime
is limited to 120 seconds and stdout to the existing report byte cap. On
timeout or oversized output the process group is killed. Stderr is discarded;
the reviewer emits a generic refusal without leaking the connection URL.

The replay must match the independently selected journal, report kind,
window, identity and every typed JSON field (including decimal strings and
array order). Whitespace and object-key order can differ; the receipt
separately records exact byte equality and the recomputed report hash.
The exporter exit code must agree with the signed reconciliation status.
Exit 0 means the selected exporter reproduced a reconciled report; exit 2
means it reproduced a report with exceptions; exit 1 refuses and does not
publish a receipt. The receipt is exclusively created with mode 0600.

This establishes a matching replay **conditional on the selected exporter
and authorized database connection being genuine**. It does not independently
authenticate the executable build, qualify real venue completeness, prove
external retention, authorize trading or establish regulatory compliance.
The new automated regressions use disposable signed reports and a fixture
exporter; real database acceptance is a separate restricted-export
qualification and deployment-specific exercise.

### Native signed replay qualification (synthetic private PostgreSQL)

The existing restricted-export qualification now exercises the actual Rust
exporter, Ed25519 signatures, window partition review and replay wrapper
against a disposable PostgreSQL cluster with only a private Unix socket:

```sh
python3 -B scripts/qualify_execution_report_export.py --pg-bindir "$(pg_config --bindir)"
```

Run this qualification as an unprivileged Linux user with PostgreSQL server
binaries, the pinned Rust toolchain, Python and OpenSSL available. The Rust
fixture independently selects the journal digest and restricted database
identity before signing. A synthetic order is created in the first window
and its fill occurs exactly at the next window's inclusive boundary. The
complete and both window reports are signed and replayed with the actual
native binary. All three must match byte-for-byte and the signed partition
must reconcile native amounts and identities. A persisted reservation breach
then produces the expected exit-2 warning on all three new reports without
suppressing their valid amounts.

The original signed reports are also replayed with the wrong principal,
column UPDATE grant, row-level security, revoked SELECT grant, and changed
journal. All fifteen replay attempts must refuse without a receipt. In both
snapshot states a genuinely signed altered fee amount must independently
verify as a signature but fail actual replay. Temporary keys, test binaries
and evidence are removed with the fixture directory. These tests are part
of the hosted private-cluster qualification, with additional standalone
Python orchestration regressions in the lint job.

This qualifies a real local database and native producer on synthetic data;
it does not qualify an actual account, production database, external source
or retention custody, or establish regulatory approval.

### Replay signed Spot trade evidence against the selected native journal

The offline Spot attester verifies an independently reconstructed comparison
of retained local trade evidence and selected captured venue pages. It cannot
on its own prove that the retained price, trade identity, fee or timestamp
came from the selected OMS database. On Linux, use the separate native
replay command for that additional check:

```sh
python3 scripts/replay_spot_trade_review.py \
  --selection /private/spot/selection.json --selection-sha256 "$SELECTION_SHA256" \
  --report /private/spot/report.json --report-sha256 "$REPORT_SHA256" \
  --trade-evidence /private/spot/trades.json --trade-evidence-sha256 "$TRADES_SHA256" \
  --manifest /private/spot/manifest.json --manifest-sha256 "$MANIFEST_SHA256" \
  --review /private/spot/review.json --review-sha256 "$REVIEW_SHA256" \
  --capture-dir /private/spot/captures \
  --public-key /private/spot/signer.pem --signature /private/spot/signature.bin \
  --signer-key-sha256 "$SIGNER_SHA256" \
  --database-identity-sha256 "$DATABASE_SHA256" --journal-sha256 "$JOURNAL_SHA256" \
  --account-scope-sha256 "$ACCOUNT_SCOPE_SHA256" \
  --exporter /private/bin/export-execution-report --exporter-sha256 "$EXPORTER_SHA256" \
  --output /private/spot/native-replay.json
```

Select all digest pins independently of an untrusted evidence bundle. Use
the separately authorized restricted database URL in
`APEXES_EXECUTION_REPORT_POSTGRES_URL`. As for the report replay, the
trusted executable is copied into a sealed Linux memfd; unrelated environment
settings and credentials are not forwarded. No signing key or network
venue API credentials are needed. All signatures, raw selected capture
digests and reconstructed review fields must pass before database access.

The native producer uses its explicit `--trade-evidence` mode and the
exact independently pinned selection. It must return the entire typed
trade evidence object including the same embedded report, ordered fill
identities, decimal strings, fees, exchange IDs and timestamps. A changed
identity or price fails even when aggregate amounts and the report digest
remain the same. JSON formatting differences are allowed but recorded
separately with original and replayed byte digests. Output is bounded to
64 MiB and runtime to 120 seconds. All pinned inputs are rechecked before
exclusive mode-0600 receipt publication. No receipt is published on
refusal or when the output already exists.

Exit 0 means a clean native replay and matched selected trade comparison.
Exit 2 means a successful native replay with the original OMS warning
status or a genuine selected venue difference; that difference remains
visible rather than being treated as a replay failure or successful
external reconciliation. Exit 1 refuses replay without a new receipt.
The original signed offline statement stays unchanged in the new receipt;
the replay status is a separate field.

The account-scope pin identifies the selected capture scope, not proof
that it belongs to the OMS journal: the schema-wide journal still has no
account foreign key. This procedure does not authenticate venue captures,
verify external completeness, prove executable build provenance, establish
external custody or authorize trading or regulatory approval. The hosted
private PostgreSQL fixture exercises clean and reservation-warning
exports, wrong-principal refusal, and changed-capture refusal using the
actual native binary and synthetic venue pages.

### Reproduce the entire selected signed window partition

For an operator-authorized restricted snapshot, the Linux-only
`scripts/replay_execution_partition.py` combines signature admission,
partition reconciliation and native report reproduction in one bounded
operation. The manifest is the same version-1 manifest used by the
offline window partition reviewer. Independently establish the expected
manifest, exporter, signer public-key fingerprint, database identity and
journal digests. Do not derive these trust pins from a destination that
supplies untrusted evidence.

```sh
python3 scripts/replay_execution_partition.py \
  --manifest /private/review/manifest.json \
  --manifest-sha256 "$SELECTED_MANIFEST_SHA256" \
  --signer-key-sha256 "$SELECTED_SIGNER_SHA256" \
  --database-identity-sha256 "$SELECTED_DATABASE_SHA256" \
  --journal-sha256 "$SELECTED_JOURNAL_SHA256" \
  --exporter /private/bin/export-execution-report \
  --exporter-sha256 "$SELECTED_EXPORTER_SHA256" \
  --output /private/review/partition-replay.json
```

Use the same authorized read-only database URL environment variable and
exporter ownership, permissions and independently selected executable
requirements as single-report replay. All complete/window signatures,
selections, exact journal pins, partition boundaries, counts and native
amounts are admitted before any database-connected executable starts.
The selected exporter is copied and sealed once, and the same sealed
bytes and restricted environment are used for every member in manifest
order. Each export must independently reproduce all typed fields and
its expected exit status. Reports with equivalent JSON formatting may
pass typed comparison but their byte differences are recorded.

The campaign permits at most 32 windows plus one complete report, with
128 MiB cumulative retained and replayed report bytes separately. Each
export has at most 120 seconds and the whole campaign has a 600-second
monotonic budget, including admission and final checks. These bounds
are not a hard external OS watchdog for signature verification or file
I/O. All original evidence descriptors stay open and are rechecked
before the one exclusive 0600 receipt is published. A failed later
window, mutated input, timeout, oversized result or conflicting pin
refuses without publishing a partial receipt. Existing outputs are
never overwritten.

The receipt binds every member's selection, signature and retained and
recomputed report hashes, window, index and status, and retains the
partition reconciliation facts. Exit 0 means a fully reproduced clean
partition; exit 2 means every member reproduced the same exception
state. Structural exceptions preserve unavailable amounts; warning-only
states retain reconciled native totals. Exit 1 means no new receipt.

This is not one shared SQL transaction across all members. The native
exporter independently checks the same selected journal digest in each
restricted snapshot; the operator should use an isolated restored copy
to prevent concurrent changes. The receipt does not prove continuous
database immutability, executable build provenance, exchange completeness,
external custody or regulatory compliance. The qualification fixture
replays clean and reservation-warning partitions against disposable
PostgreSQL and refuses the aggregate replay under each existing wrong
principal, grant, row-level security, revoked SELECT and journal drift
drill. No production account or service is used by these tests.

### Exact native report amount reconciliation

Complete reports, UTC-window projections and retained trade-evidence
validation sum recorded decimal quantities and native fees without dropping
nonzero fractional digits. The accumulator uses bounded scaled integers
(28 fractional digits and at most 50,000 fills per group) and converts only
the final group total back to Decimal. If the exact total is not representable,
the requested report or retained projection is refused; a rounded amount is
never reported as reconciled. A representable final total remains valid even
if an intermediate partial sum would not fit. Existing exact report decimal
serialization, journal hashes, identity keys, warning/exception policies,
and UTC half-open window semantics remain unchanged. Distinct currencies
are never added or converted, and no new account or venue identity is
inferred. This is read-only reporting, not a change to order accounting,
settlement, external custody or regulatory approval.

#### Cross-check retained exception and reservation identities

The independent window partition reviewer checks the native version-3
exception inventory against complete and window activity identities before
publishing a receipt (and before the partition replay invokes the selected
exporter). A recognized order-level diagnostic must identify an order but
not a fill; a fill-level diagnostic must identify both. Duplicate or
unsupported exception rows, conflicting fill owners, and mismatched
reservation, unresolved-submission or unpriced-fee counts are refused.
Unknown order/submission states must retain their corresponding structural
diagnostics; a warning-only report cannot claim clean native amounts while
omitting required status evidence.

Each persisted reservation breach must have exactly one matching warning
and retain its typed diagnostic fields. Its listed fills must exist in the
partition and identify the breached order in the correct activity window;
they cannot be shared between reservations or contradict an exception's
fill owner. Every window with activity for a breached order must list at
least one corresponding retained fill. If only breached orders filled in
a window, every fill must be covered by their retained inventory. An orphan
order must instead be absent from creation inventory and have explicit
orphan-fill evidence. An order with activity in an earlier window than its
creation must retain a matching predating-fill diagnostic. A predating
diagnostic naming a later window is itself contradictory.

These checks distinguish internally contradictory signed data from genuine
structural diagnostics. The latter still suppress window amounts and
produce the existing warning exit status rather than a successful native
amount match. Warning-only reservation evidence retains native amounts.
The reviewer also checks that fee/quantity inventories are compatible with
fill counts and that amount-bearing instrument identities have the native
producer's recognized venue, product and side. Diagnostic reservation
values are not interpreted as usable capital.

These are consistency checks over explicitly retained identities, not a
reconstruction of every order-to-fill relationship: same-window event
ordering and unlinked fill ownership are not independently proved. Native
replay remains the additional source check; neither signed review nor
native replay establishes external venue completeness or custody.

### Portable retained partition replay evidence

The signed partition replay tool can publish a single bounded bundle
instead of its JSON-only receipt. Use the same independently selected
manifest, signer, journal, database identity and executable pins, but
replace `--output replay.json` with `--bundle-output replay.bundle`.
The JSON receipt remains available on standard output. The two output
options are mutually exclusive: there is no second publication that
can fail after the first has succeeded.

The bundle retains the actual complete and window report byte strings
returned by the selected sealed exporter. It uses a fixed versioned
magic header, a big-endian unsigned 64-bit member count, a length-prefixed
canonical JSON receipt, then one length-prefixed byte string for each
replayed report, in manifest order. There are no filenames, extraction,
compression, implicit truncation or trailing bytes. The normal
128 MiB aggregate report limit and 64 MiB member limit apply, with an
additional 256 KiB receipt bound. This is private evidence that may
contain trading/account identifiers; handle it with the same access
controls as the signed report inventory. A successful run publishes
only after every replay and input pin check succeeds, using the
existing exclusive mode-0600 file writer. It does not overwrite an
existing destination. An interrupted write is not a trusted bundle:
retain the complete file digest independently.

A separate reviewer can now revalidate the bundle on an offline
machine with the original selected signed manifest and its files:

```sh
python3 scripts/review_execution_replay_bundle.py \
  --manifest manifest.json --manifest-sha256 "$MANIFEST_PIN" \
  --bundle replay.bundle --bundle-sha256 "$BUNDLE_PIN" \
  --exporter-sha256 "$EXPORTER_PIN" \
  --signer-key-sha256 "$SIGNER_PIN" \
  --database-identity-sha256 "$DATABASE_PIN" --journal-sha256 "$JOURNAL_PIN" \
  --output offline-review.json
```

The offline reviewer needs no exporter binary, private signing key,
database credentials or network connection. It rechecks original
report signatures and window partition integrity, reconstructs every
member's typed equality, raw byte equality, digest, length, order and
reconciliation status, then compares the entire reconstructed producer
receipt to the retained receipt. Reformatted but typed-equal replay
bytes do not become exact byte matches. Missing, duplicated, reordered
or altered report preimages, forged counts or status flags, changed
signatures and mismatched independent pins refuse without new output.
Warnings retain their existing exit-two and amount-availability
semantics; structural exceptions continue to suppress amounts.

The offline review explicitly records that it did not replay the
database or execute the exporter. A selected bundle digest binds its
bytes, not the identity of the producer or the fact that the producer
actually executed the selected binary. Reconstructed producer claims
are not independent database execution evidence: someone could copy
the signed original bytes into a bundle. External custody, exporter
build provenance, authenticated exchange reconciliation and regulatory
certification remain outside this qualification. The private native
PostgreSQL fixture now exercises the actual portable producer and
offline verifier for both clean and warning-bearing reports.

### Selected Spot gross quote turnover

The offline `scripts/review_spot_trade_quote.py` reviewer supplements the
exact retained Spot trade comparison with gross quote turnover. It
requires the same independently selected OMS window, original report,
local trade evidence, capture manifest and exact capture pages. It
additionally requires a separately pinned canonical quote mapping:

```json
{
  "schema_version": 1,
  "kind": "binance_spot_selected_quote_assets",
  "account_scope_sha256": "<selected account scope digest>",
  "database_identity_sha256": "<selected database identity digest>",
  "journal_sha256": "<selected full journal digest>",
  "window": {
    "start_inclusive": "2026-12-07T00:00:00Z",
    "end_exclusive": "2026-12-07T00:00:01Z"
  },
  "pairs": [
    {"symbol": "BTCUSDT", "base_asset": "BTC", "quote_asset": "USDT"},
    {"symbol": "ETHUSDC", "base_asset": "ETH", "quote_asset": "USDC"}
  ]
}
```

Encode the mapping as canonical JSON (sorted object keys, compact
separators and a trailing newline). List exactly the selected capture
symbols, in symbol order; every symbol needs an explicit distinct base
and quote asset whose concatenation equals the selected Binance symbol.
The tool never derives assets by splitting symbols. The caller is
responsible for the historical instrument metadata and independent
mapping selection; the digest does not authenticate that metadata.

```sh
python3 scripts/review_spot_trade_quote.py \
  --selection selection.json --selection-sha256 "$SELECTION_PIN" \
  --report window.json --report-sha256 "$REPORT_PIN" \
  --trade-evidence trades.json --trade-evidence-sha256 "$TRADES_PIN" \
  --manifest capture-manifest.json --manifest-sha256 "$MANIFEST_PIN" \
  --capture-dir captures \
  --quote-mapping quote-pairs.json --quote-mapping-sha256 "$PAIR_PIN" \
  --output gross-quote-review.json
```

The local modeled amount is fill price times base quantity. The venue
modeled amount is computed independently from retained venue price and
quantity; venue reported gross quote is the original `quoteQty` value.
Arithmetic uses unrounded integer products at scale 56 and preserves
even sub-28-decimal residues; it is not an exchange rounding rule. The
review compares the amounts and the existing exact trade identities,
and reports missing or changed trades and per-trade quote differences.
Offsetting discrepancies cannot be hidden by equal aggregate turnover.

Totals are grouped by exact selected symbol/base/quote/side and by
native quote asset/side. Buy and Sell are separate, and currencies
are never combined or converted. Native fees stay separate even when
the fee asset is the quote asset. Neither a modeled total nor a match
is evidence of actual OMS quote debits, historical marks, account
ownership, independent venue authenticity, completeness or regulatory
certification. A quote discrepancy can reflect rounding, but no
rounding tolerance or inferred explanation is applied. Empty retained
activity is not proof of venue coverage.

Exit zero means no selected trade or quote differences and a reconciled
local snapshot; exit two retains valid differences or warning-bearing
snapshots; exit one refuses invalid or unavailable evidence without
publishing new output. Structural exceptions suppress native amounts
and cannot produce a quote review. The existing exact trade identity
receipt schema is unchanged. The reviewer uses only pinned local
files, enforces capture and output bounds, and publishes a private
exclusive receipt. No account credentials or network calls are needed.

### Verified capital-journal sequence intervals

Retain the independently selected journal identity and exact evidence at
both boundaries. The new native offline interval API and CLI require the
same account and exact raw genesis and operation prefix, including the
original UUID, command and outcome bytes. Both heads are independently
replayed against their separately retained selections. A semantically
equivalent but rewritten earlier row is not an append-only extension.

```sh
cargo run --locked -p apexes-oms --bin verify-capital-journal-interval -- \
  prior-selection.json prior-evidence.json \
  current-selection.json current-evidence.json
```

The distinct version-1 interval report covers operation sequences
`(prior, current]`, not UTC time. Opening and closing state come from the
verified selected prefixes. Gross spend, receipts, native fees and
operation counts are recomputed from the suffix using the native report
arithmetic, with prior fill identities seeded to prevent double-counting
exact retries (including atomic batches). Refusal and freeze diagnostics
retain the original sequence and local classifications. A freeze that
predates the interval is not a new transition. An identical head gives
an empty activity interval, retaining its opening/closing state.

Risk-bound exposure peaks are recomputed across the opening state and
each intervening state under the original fixed policy, rather than
subtracting lifetime peaks. An unbound account has unavailable exposure.
No new risk rules, submission behavior, journal encoding or existing
full-prefix report format are changed. Both input selections retain
the existing 10,000-operation and byte bounds independently; the
existing offline verification is required for each. The command emits
one JSON report on success and no success report on invalid evidence.
It does not require a database, exchange connection or trading secrets.

An append-only match is conditional on independently trusted selected
heads; it is not source authentication, exchange completeness, external
reconciliation, time-window evidence, regulatory certification, or
trading authority. Keep the input evidence and output private.

### Verified capital execution inventory

The independently selected complete capital-journal prefix can also be
reviewed as an execution inventory without access to the original database:

```sh
cargo run --locked -p apexes-oms --bin verify-capital-execution-inventory -- \
  selected.json evidence.json
```

Keep the selection independently of the candidate evidence. The verifier
first performs the existing full native replay and digest checks, then
enumerates only executions from applied commands. Each distinct opaque
fill identity carries its original order, strategy, spend and receive
assets, exact debit amounts and fees, first operation UUID and sequence,
and repeat count. The occurrence inventory retains the original order
of every applied fill, including exact retries, with a zero-based
batch index (null for single fills). A failed atomic batch contributes
nothing, including any otherwise valid prefix of that batch. Terminal
reservations remain available for identity verification after release.

Per-strategy and account totals keep gross spend, gross receipts and
fees separate by native asset. Receipt-asset fees are not netted into
gross receipts. Exact repeats contribute only repeat counts. The
verifier requires exact monetary accumulation and reconciliation to
the native aggregate and final retained execution membership. Overflow
or discarded precision refuses rather than rounding. This is a new
separate report; existing full-prefix and interval formats are unchanged.

The journal's existing evidence limits apply. At most 20,000 applied
execution occurrences, including repeats, are admitted; the CLI caps
serialized output at 64 MiB and refuses before writing any success
report on invalid or oversized evidence. No silent truncation occurs.

An empty inventory is evidence about the selected local journal, not
proof of no external activity. Opaque fill IDs are not parsed into
exchange identifiers, and sequence numbers are not execution timestamps.
The inventory does not authenticate external execution identities or
reconcile the venue, certify regulatory compliance, or authorize
trading. Keep all selected evidence and outputs private.

### Real Spot Testnet database and venue qualification

An end-to-end Spot post-trade export, read-only venue capture, reconciliation,
and detached Ed25519 attestation drill was qualified on macOS against an actual
Spot Testnet PostgreSQL 17.11 database (`apexes_testnet_ui`, populated by live
`testnet-5f1fa1ca` orders/fills and operator-halt refusals) and real Binance
Spot Testnet `GET /api/v3/myTrades`:

- **Restricted database export (`export-execution-report`)**: Connected as a
  non-superuser, read-only login role (`SELECT` only on `orders`, `fills`, and
  `oms_pre_trade_risk_refusals`; no write, owner, or schema `CREATE` grants)
  with pinned `database_identity_sha256`. Complete export reconciled 9 orders
  (6 `Filled`, 3 `Cancelled`), 6 fills, and 149 `managed_spot_health_blocked`
  pre-trade risk refusals (`reconciled=true`, exit 0). Windowed export and
  `--trade-evidence` / `--submission-refusals` projections for UTC window
  `[2026-12-09T09:59:00Z, 2026-12-09T10:02:00Z)` all exited 0 against the
  pinned `journal_sha256`.
- **Read-only Spot Testnet capture (`capture_spot_trade_history.py`)**: Queried
  `https://testnet.binance.vision/api/v3/myTrades` for `BTCUSDT` over the same
  UTC window using scoped read-only HMAC credentials (exit 0, 6 rows).
- **Aggregate, per-trade identity, and gross quote reviews**:
  `review_spot_trade_aggregates.py`, `review_spot_trade_identities.py`, and
  `review_spot_trade_quote.py` all exited 0 with `aggregate_match=true`,
  `selected_trade_identity_match=true` (`matched_count=6`, 0 missing/changed),
  and `selected_trade_quote_match=true` (`Buy` `57.803396 USDT`, `Sell`
  `57.831348 USDT`, 0 delta).
- **Detached Ed25519 attestation (`attest_spot_trade_review.py`)**: `prepare`,
  `openssl pkeyutl -sign`, and `verify` succeeded (`signature_verified=true`).
  Sealed `memfd_create` / `/proc/self/fd` native replay
  (`replay_spot_trade_review.py`) remains Linux-only (skipped on macOS).

This qualifies interoperability against real Spot Testnet data and a restricted
PostgreSQL principal; it is not mainnet production custody, external S3
COMPLIANCE retention, real USD-M qualification, or regulatory certification.

### Read-only acquisition of selected USD-M Perpetual responses

The `scripts/capture_usdm_history.py` command acquires raw read-only Binance
USD-M Futures responses for `review_usdm_trade_evidence.py` and
`review_usdm_income.py`. It targets fixed HTTPS hosts (`https://fapi.binance.com`
for `mainnet` and `https://demo-fapi.binance.com` for `demo`), disables proxy
and redirect handling, and admits only `/fapi/v1/time`, `/fapi/v1/userTrades`,
and `/fapi/v1/income`.

Provision a read-only HMAC credential through the protected process environment
as `APEXES_USDM_CAPTURE_API_KEY` and `APEXES_USDM_CAPTURE_HMAC_SECRET`, and pin
its `SHA-256("apexes-usdm-capture-api-key-v1\0" || network || "\0" || api_key)`
fingerprint in the capture configuration JSON.

```sh
umask 077
python3 scripts/capture_usdm_history.py \
  --selection selection.json --selection-sha256 "$SELECTION_SHA256" \
  --report report.json --report-sha256 "$REPORT_SHA256" \
  --config usdm-capture-config.json --config-sha256 "$CONFIG_SHA256" \
  --output-dir /trusted/private/usdm-capture
```

The command validates the pinned `Perpetual` OMS report before any network
request, checks venue clock closure (`serverTime > end_exclusive_ms`), optionally
bisects saturated 1000-row pages when `"partition_saturated_pages": true`, and
publishes exclusive `0o600` raw response files alongside `manifest.json`
(`binance_usdm_usertrades_selection`), `income-manifest.json`
(`binance_usdm_unfiltered_income_selection`), and `capture-receipt.json`.
Tests exercise wire-shaped fixtures, HTTP error redaction, saturated-page
bisection, and end-to-end interoperability with `review_usdm_trade_evidence.py`
and `review_usdm_income.py`; real USD-M Demo/Mainnet account qualification
remains separate.

### Real USD-M Futures Demo database and venue qualification

An end-to-end USD-M Perpetual post-trade export, read-only venue capture, and
trade/income reconciliation drill was qualified on macOS against real Binance
USD-M Futures Demo (`https://demo-fapi.binance.com`) and a restricted
PostgreSQL login role (`apexes_report_reader`, `SELECT`-only on `orders`,
`fills`, and `oms_pre_trade_risk_refusals`):

- **Demo Perpetual fills (`demo-fapi.binance.com`)**: Placed a flat
  round-trip `BTCUSDT` Perpetual `MARKET` sequence (`BUY` `0.0020` @
  `50510.10`, order `28721346220`, trade `567380173`; `SELL` `0.0020` @
  `50480.10`, order `28721346333`, trade `567380257`; position flat `0.0000`)
  and verified real wire responses for `/fapi/v1/userTrades` (including
  `pair`, `baseQty`, and `marginAsset`) and `/fapi/v1/income` (where a closing
  fill emits both `REALIZED_PNL` `-0.06000000` `USDT` and `COMMISSION`
  `-0.04038408` `USDT` under the same `tranId`, keyed by `(incomeType, tranId)`).
- **Restricted database export (`export-execution-report`)**: Complete export
  reconciled 2 orders and 2 fills (`reconciled=true`, exit 0); windowed export
  and `--trade-evidence` for `[2026-12-09T15:05:20Z, 2026-12-09T15:05:40Z)`
  exited 0 against the pinned `journal_sha256`.
- **Read-only USD-M Demo capture (`capture_usdm_history.py`)**: Queried
  `https://demo-fapi.binance.com/fapi/v1/userTrades` and `/fapi/v1/income`
  for `BTCUSDT` over the same UTC window (exit 0, 2 trade rows, 3 income rows).
- **Trade, income, realized P&L, and mark-to-market reviews (`review_usdm_trade_evidence.py`, `review_usdm_income.py`, `review_usdm_realized_pnl.py`, `review_usdm_mark_to_market.py`)**:
  All exited 0 with `selected_trade_identity_match=true`,
  `selected_trade_quote_match=true`, `fully_matched_trade_count=2`,
  `all_selected_realized_pnl_values_match=true` (`2/2` matched, `0`
  disagreements), `venue_reported_realized_pnl_by_asset` `USDT`
  `signed_net=-0.06`, and ending flat `BTCUSDT` mark-to-market valuation
  replayed against `https://demo-fapi.binance.com/fapi/v1/markPriceKlines`.
- **Dual-key Ed25519 income attestation and raw gateway rejection attestation (`attest_usdm_income_review.py`, `attest_submission_refusals.py`)**:
  Verified `prepare-capture`, `prepare-review`, and `verify` with distinct
  Ed25519 collector/reviewer keys (`distinct_key_pins_verified=true`,
  `collector_signature_verified=true`, `reviewer_signature_verified=true`),
  and verified OMS Migration 8 `submission_refusal_reason` export and Ed25519
  attestation (`signature_verified=true`).
- **Deterministic compliance bundle (`format_compliance_report.py`)**:
  Formatted pinned selection, execution report, realized P&L, and mark-to-market
  artifacts into canonical JSON (`apexes_post_trade_compliance_bundle`) and
  CSV-injection-safe CSV with `regulatory_certification=false` and
  `submission_authorized=false`.

- **Linux `memfd_create` replay and retention suites (`colima`, `python:3.13-slim`)**:
  Qualified all 150 tests across `test_replay_*.py` (70/70),
  `test_qualify_signed_execution_replay.py`,
  `test_review_execution_replay_bundle.py`, and `test_retain_*.py` (80/80)
  inside a Linux container with `os.memfd_create` and `F_ADD_SEALS`.

- **Local MinIO S3 Object Lock `COMPLIANCE` retention (`apexes-minio` over HTTPS)**:
  Qualified `retain_execution_export.py` (`archive` + `retrieve`,
  `object_lock_mode=COMPLIANCE`) and `retain_submission_refusals.py` (`archive` +
  `retrieve`, `object_lock_mode=COMPLIANCE`) against a live TLS-enabled MinIO
  container (`cgr.dev/chainguard/minio:latest`, Object Lock enabled) with
  exact-version readback and Ed25519 signature verification.

- **Live-engine USD-M Demo session execution + end-to-end MinIO retention**:
  Ran `futures-demo-operator` (`plan` -> `provision` -> `prepare-execute` ->
  `check-runtime` -> `execute`) with `deploy/strategy.futures-demo.example.drift`
  against `demo-fapi.binance.com` and an ephemeral PostgreSQL instance,
  producing a real live-engine `BTCUSDT` fill (`orderId` `28721985092`,
  `tradeId` `567555505`, `BUY` `0.0020` @ `50208.00`, fee `0.0401664000`
  `USDT`), then ran `export-execution-report` (`complete`, `window`,
  `--trade-evidence`, `--submission-refusals`), `capture_usdm_history.py`,
  `review_usdm_{trade_evidence,income,realized_pnl,mark_to_market}.py`
  (`1/1` matched, `0` mismatches, `markPriceKlines` `50200.45461137`,
  ending marked notional `100.40090922274` `USDT`, unrealized P&L
  `-0.01509077726` `USDT`), `attest_usdm_income_review.py` (dual-key Ed25519
  `distinct_key_pins_verified=true`), `format_compliance_report.py`
  (canonical JSON + CSV-injection-safe CSV), and `retain_execution_export.py`
  (`archive` + `retrieve` against `apexes-minio` `COMPLIANCE` Object Lock,
  `exact_version_readback_verified=true`). The demo position was closed
  afterwards so the demo account remains flat.

This qualifies interoperability against a live-engine USD-M Demo session,
real USD-M Demo wire responses, a restricted PostgreSQL principal, Linux
`memfd_create` replay, and local MinIO S3 Object Lock `COMPLIANCE` retention;
external multi-account AWS S3 custody (deferred for a future feature) and
organizational regulatory certification remain separate.
