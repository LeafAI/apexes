# Original-owner local recovery archive (#825)

The current owned OMS schema requires the active journal and startup baseline
to be empty before a new idle claim. Clearing the unresolved marker alone
would not safely finalize a session. This increment implements only the
first prerequisite: immutable-by-application retention of the exact original
local journal in the same canonical schema.

## Explicit privileged boundary

This is a library operation, not a CLI, automatic migration, or release
operation. Independently select the original migration database identity,
credential/configuration owner, positive epoch, and nonnil session UUID.
Use the original migration principal that owns the canonical schema and all
its application relations. The ordinary runtime principal has no archive
read, insert, update, delete, truncate, references or trigger privileges.
The archive relation is optional in an existing combined schema. Initial
runtime provisioning and grants remain unchanged; do not run the fresh
epoch-zero grant script against an active or archived schema.

Under the canonical exclusive lock, call
`recovery::archive::inspect_local_archive` with the independently selected
migration URL, database identity, owner, epoch and session. The returned
candidate contains the original identity, exact byte count, digest, order
count and fill count. The initial inspection never creates a relation.
The entire active journal is revalidated: original unresolved marker and
baseline, fully available startup wallet, accepted terminal orders, no
pending order or nonzero signed quantity, at most 20 orders and fewer than
1000 fills. No remote account or provenance claim is made.

After independently reviewing the original selection, call
`preserve_local_archive` with the exact candidate. The API rechecks the
identity and digest under the same lock and a SERIALIZABLE transaction,
locks the original owner row without updating it, and creates the archive
relation only if needed. Creation and first insertion are atomic. An
existing selected epoch/session record is never overwritten, even when its
contents match. The runtime grants remain unchanged; broad default or
column ACLs cause refusal. The archive table has primary-key epoch and
unique session UUID and refuses unexpected relation shape, ownership,
triggers, inheritance, or rewrite rules.

## Exact bytes and readback

The snapshot is PostgreSQL JSONB rendered as UTF-8 text with fixed
transaction-local timezone, date, interval, byte and float display settings.
It includes the original owner and immutable baseline rows, all columns
of orders and fills, their original IDs, exchange IDs, delivery sequences,
and decimal values. Ordering is explicit. The payload is bounded to 2 MiB
and stored as text so the SHA-256 identifies exact bytes, rather than a
parsed/reencoded representation. Do not parse numeric values into
binary floating point or rewrite the snapshot when retaining it externally.
The format is versioned and intended to be read using the matching database
representation; a change in representation that alters bytes refuses.

The writer reconstructs the full current snapshot after the insert,
compares stored bytes and digest before commit, and checks them again
under the original lock after commit. Independent inspection verifies the
matching archive against the original live journal. Mismatch, changed
owner, unexpected access or duplicate selected record refuses. A timeout
or ambiguous commit/readback requires independent inspection; never retry
automatically. This is not tamper-proof against a privileged database
owner or a cloned or impersonated server. Retain the independent digest and
backup separately.

## Outstanding finalization

Neither preservation nor inspection deletes or moves the active journal,
resets a sequence, changes the owner marker, claims a replacement epoch,
or grants any exchange, release, or restart authority. The local archive
is not evidence of a flat exchange. Fresh authenticated scoped history,
independent archive review, a separately qualified transactional reset or
epoch-aware journal design, and recovery of ambiguous finalization outcomes
are still required before another session can be admitted. No live
credential or production database was used in the isolated tests.
