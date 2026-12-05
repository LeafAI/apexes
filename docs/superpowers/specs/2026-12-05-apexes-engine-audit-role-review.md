# 11.2 — Selected engine control audit role review

Refs #245. The engine control audit records unauthorized requests,
WebSocket connection roles, commands before effect, role-denied
commands, managed resume refusals and canary health reads. This
read-only reviewer summarizes a selected engine-only JSONL log against
a separately selected, credential-free expected-role manifest. The
engine's authentication, command dispatch and audit format are unchanged.

## Select evidence

Select a quiescent log from a single fixed role configuration.
Construct the expected role manifest independently from the log, with
schema_version 1 and an actors object mapping names to operator or
viewer. Do not include credentials or token configuration strings.
Retain SHA-256 commitments to the exact bytes of both inputs separately.

```sh
python3 -B scripts/review_engine_audit.py engine.jsonl \
  --sha256 <selected-audit-digest> --roles roles.json \
  --roles-sha256 <selected-role-manifest-digest>
```

The reviewer accepts the current fixed engine action and detail
schemas, including both the string and structured command variants.
The existing gateway reviewer retains its object-only detail default.
The manifest is bounded to 64 KiB and 512 named identities; audit
bounds are 64 MiB, 4 KiB per record, 250,000 rows and at most 512
observed non-unauthorized-action identities. Both inputs must be singly
linked regular files. The existing bounded reader checks observed
file and immediate directory identity. Keep the inputs and ancestors
controlled and immutable; this is not a cross-file snapshot or a
hostile-filesystem sandbox. Older, mixed or future action schemas may
be refused; the selected file is not modified.

## Review contract

Output contains counts by expected operator, viewer or unlisted role,
with fixed command categories and observed connection roles. A
pre-effect command record means the engine reached the pre-effect
audit call, not that a command was applied, queued, or delivered.
A managed ResumeTrading refusal is separate from a viewer role
denial and may follow a pre-effect record for the same command.
No subtraction is used to infer successful command counts.

Discrepancies count unlisted actors, mismatched connection roles,
commands lacking an earlier recorded connection for that actor,
viewer pre-effect commands or managed resume denials, operator
role denials, and aggregate excess managed resume denials over
pre-effect resume attempts (per actor, not correlated pairs).
Unexpected but structurally valid observations remain visible rather
than being dropped. Timestamp monotonicity is not required; clock
adjustments and concurrent logging are legitimate.

A successful receipt binds both selected file digests and contains
only fixed categories and counts, not raw actor names, parameter
values, or incident reasons. A refused CLI invocation emits no
positive receipt or raw row data. The expected roles are caller-
selected assumptions, not verification of the live token set.
Audit failures, missing records, config changes and concurrent
connections can all affect interpretation. No per-request or
per-session identifiers exist in these engine records.

## Verification

```sh
python3 -B -W error::ResourceWarning -m unittest discover -s scripts \
  -p test_review_engine_audit.py -v
cargo test --locked -p apexes-engine --test session_ws \
  viewers_can_watch_but_not_command_and_actions_are_attributed_to_people
```

Twelve new Python regressions exercise all current command variants,
role discrepancies, managed refusals, strict framing, file selection,
bounded input, redaction, and CLI refusal. The existing engine
WebSocket RBAC integration fixture now runs the actual offline
reviewer on its emitted synthetic audit log on Unix. No real actor
or credential is acquired. The summary does not prove runtime token
configuration, command effects, complete logging, independent
provenance or deployment authorization. Issue #245 remains in progress.

## Joint selected engine and gateway audit set

A standalone engine review now retains both the selected audit and its
role manifest descriptors through the entire comparison, followed by
a final streaming digest pass and identity checks. The existing
gateway policy review uses the same prepared-input contract. Neither
standalone report schema changes.

For a separately selected, quiescent pair of logs, the optional joint
review takes a directory with five fixed, singly linked regular files:

- `engine.jsonl`: one engine-only audit log.
- `engine-roles.json`: independently selected expected engine roles.
- `gateway.jsonl`: one gateway-only audit log.
- `gateway-policy.json`: independently selected expected route modes.
- `audit-set.json`: a schema-version-1 selection manifest.

The manifest shape is:

```json
{
  "schema_version": 1,
  "kind": "selected_engine_gateway_audit_set",
  "sha256": {
    "engine.jsonl": "<64 lowercase hex digits>",
    "engine-roles.json": "<64 lowercase hex digits>",
    "gateway.jsonl": "<64 lowercase hex digits>",
    "gateway-policy.json": "<64 lowercase hex digits>"
  }
}
```

Use exact SHA-256 digests and retain the manifest digest independently
of the review directory. Do not include authentication secrets,
arbitrary paths, or unrelated logs. Select each policy from the
intended fixed configuration rather than inferring it from observed
audit rows. The CLI is read-only:

```sh
python3 -B scripts/review_audit_evidence_set.py evidence/audit \
  --sha256 <independently-selected-manifest-digest>
```

The reviewer opens all five selected files and retains their immediate
directory descriptors before either component's semantic pass. It
checks distinct regular-file identities, fixed manifest keys,
individual byte limits and exact selected digests. Both semantic
passes reuse the existing streaming parsers. All five inputs receive
a final streaming digest pass and identity checks before successful
report publication. It is not an atomic filesystem snapshot; provide
a stable, trusted evidence directory.

The report includes both unchanged component reports and separate
observed coverage for engine roles/command kinds and gateway route
modes. A matching connection, pre-effect operator command, viewer
denial, or bearer authorization is only an observation. Missing
observations are not proof of absence or noncompliance. Discrepancy
indicators are separate by service: overlapping engine categories
must not be summed into unique discrepant rows. No timestamp join,
cross-service identity mapping or command/session correlation is
inferred. A structurally valid selection with discrepancies still
produces a report for investigation, not a policy pass or deployment
authorization. Missing, malformed or changed evidence refuses with
no positive report and no raw log details in diagnostics.

Local tests cover descriptor retention and cleanup, cross-component
replacement, final rehash under coalesced stat metadata, strict
manifest admission, missing coverage, separate discrepancies and
redacted output. No real service configuration, tokens or audit logs
are required.

## Shared credential admission (11.2)

Both protected engine and gateway HTTP/WS routes use the same bearer
header admission routine. Exactly one Authorization header is required;
multiple values (including identical values) or comma-combined values
are refused before hashing or identity lookup. The existing case-sensitive
Bearer scheme and surrounding ASCII space/tab handling are preserved.
Empty, oversized or non-visible credential bytes are refused. Direct
programmatic constructors still support short test fixture tokens; real
configuration uses the bounded validator.

Configured tokens must be 16–4096 visible ASCII bytes excluding commas.
Named engine identities have at most 256 ASCII name bytes and the combined
named/shared set at most 512 identities. The names shared, anonymous and
unauthenticated are reserved for system audit attribution. Colon-bearing
tokens remain supported. The bounds constrain hashing, identity lookup and
audit compatibility; they do not establish adequate credential entropy.

Gateway startup now distinguishes a missing APEXES_GATEWAY_TOKEN from a
present malformed, blank or non-Unicode value: only absence selects the
previous intentionally unauthenticated mode. Invalid configured values
fail startup before connecting to upstream market data. To intentionally
run an unauthenticated local gateway, unset the variable rather than
setting it to an empty string. Gateway metrics file tokens use the same
syntax validator; DEX history continues to require a valid configured
gateway bearer and audit sink. Engine environment blank handling remains
unchanged for compatibility with its existing optional-control contract;
live engine startup retains its separate required-token gate.

Tests cover duplicate headers in both orders and identical duplicates,
combined values, malformed bytes, length and identity bounds, error
redaction, and authorization decisions on actual loopback engine and
gateway HTTP/WS routes. Refused requests retain anonymous/denied audit
attribution rather than arbitrarily selecting an authenticated role.
This increment is not hot token rotation, per-instrument permissions,
production TLS verification, user administration or complete 11.2.

## Bounded append and restart admission (#245)

The shared audit writer used by engine, gateway and custody now requires
one cooperative exclusive file lock per opened log. Share a single
`Arc<AuditLog>` within a service and give separate processes separate
audit destinations. An independently opened second writer is refused,
not blocked or silently redirected. Locking needs filesystem support;
this is not a distributed lease. Existing Unix owner, mode, link and
named/held identity checks remain. Opening now needs read access as well
as append access.

On open, an empty file is permitted. For a nonempty file, only the final
bounded JSON object record is checked, including its required LF, top-level
schema and parseable timestamp. The check reads at most 4097 bytes from
the file end regardless of log size. A torn, malformed or oversized tail
is refused without truncation or automatic repair. Preserve the original
and independently review/reconcile it before selecting a valid new sink.
Earlier records and nested detail provenance are not certified by this
startup check.

The writer admits nonblank actor/action strings of at most 256 UTF-8 bytes
without control characters, bounds nested detail traversal and encodes a
complete record including LF within 4096 bytes. Pre-write admission
refusals do not poison the sink; no partial record is written. The
fallback failure log no longer echoes actor/action/detail. The normal
success log retains existing audit content and semantics. Callers still
must avoid sensitive data in valid detail objects.

The writer records the admitted file length and checks it before each
append and after data sync, in addition to Unix identity checks. An
observable unexpected append or truncation, write/sync failure or path
replacement latches the existing reconciliation-required state; restoring
the old length does not reset that instance. This is cooperative local
append protection, not tamper evidence: same-length modifications,
racing noncooperating writers and changes restored before observation
may not be detected. Parent directories and filesystem must be trusted.
No guarantee of physical-media durability or complete audit history is
introduced. Existing role-specific pinned offline reviews remain required
for evidence qualification. Gateway/engine access policy and custody
failure handling are unchanged by this increment.

Regression command:
`cargo test --locked -p apexes-security --test audit_append_admission`.
Tests cover independent-process lock exclusion, concurrent shared writer,
restart, torn/invalid tail, boundary size, oversized/nested detail refusal,
and unexpected append/truncation. Issue #245 remains in progress for
token rotation, per-instrument RBAC and independent qualification.
