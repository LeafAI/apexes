# Read-only runtime claim preflight (#825)

The operator can plan and prepare a source-pinned run offline, but the
next step has historically been a claim of durable ownership before an
exchange observation. Operators need to inspect the provisioned runtime
principal and owner prerequisites without advancing the owner epoch or
opening a private exchange stream.

## Explicit command

Use the same exact configuration, all independent product/owner/runtime/
plan confirmations, market source and execution bounds as prepare-execute,
but select check-runtime instead of execute. Only the dedicated
APEXES_FUTURES_DEMO_DATABASE_URL is read. The migration URL, API key,
secret and relay token are not consulted. The command cannot provision a
schema, observe exchange inventory, claim a new owner or place an order.
It refuses stale or mismatched selections before reading the URL.

The underlying ownership library shares the idle admission validator
with the actual claim. The preflight acquires the canonical cooperating
PostgreSQL advisory lock on a dedicated connection and runs the checks in
a repeatable-read, read-only transaction. It checks the selected connected
database, exact search path, complete schema and migration ledger,
restricted runtime grants, immutable baseline relation, empty OMS scope,
owner digest, idle marker and nonexhausted epoch. It rolls back and closes
the connection before emitting a positive observation. It does not create
a session UUID, update a marker, advance a sequence, reserve an epoch,
insert a baseline or mutate journal state.

A busy lock, unsafe role, absent or altered schema, wrong database/owner,
dirty journal, unresolved marker or exhausted epoch fails closed.
The receipt contains only the selected plan/execution identity and
observed idle epoch, not credentials or journal data. It explicitly
states that ownership is not reserved, exchange state is not verified,
strategy execution is disabled and qualification, release and restart are
not authorized.

A successful point-in-time inspection is not proof that future admission
will succeed. The lock is released before the result; another cooperating
process may acquire it or the database may change. The actual execution
must repeat the full admission checks. This is not an attestation
against a hostile database administrator. For a refused or unresolved
owner, inspect the original marker through the existing recovery procedure
rather than resetting, reprovisioning or switching schema.

## Verification

The isolated PostgreSQL tests cover an unchanged initial and subsequent
idle epoch, exclusive lock contention, mismatched database and owner,
migration principal rejection, missing writer grants, unexpected grant or
relation, legacy baseline absence, armed and observing markers, exhausted
epoch, retained order history, sequence privileges and migration ledger
drift. The executable refusal and wrapper tests enforce exact plan
admission and no credential/relay/migration fallback. Receipt unit tests
ensure the output cannot be confused with a completed execution or
recovery receipt. The existing serial PostgreSQL CI step runs the
ignored database tests; compiled verification remains necessary.
Authenticated venue qualification remains outstanding.
