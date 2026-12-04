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
