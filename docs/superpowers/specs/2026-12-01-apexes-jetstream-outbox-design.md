# Durable producer outbox (8.3, #240)

`ProducerOutbox` is a Unix-local, single-slot, 2 MiB snapshot bound to one `DurableScope`. Create is explicit and requires an empty existing absolute private directory; open never creates missing state. An OS file lock protects exclusive cooperating ownership. The filesystem must support atomic rename, file fsync and directory fsync. Stage validates the event, increments a checked nonzero sequence and commits the exact canonical payload before any transport call. The snapshot uses a private staging file, file fsync, atomic rename and directory fsync. Recovery verifies canonical snapshot, scope, version and payload, and removes only uncommitted staging. Persistence failures poison the handle until reopened. Backpressure is explicit: a second event cannot be staged while one is pending. File operations are synchronous.

`publish_pending` persists an attempt marker before calling the publisher. Cancellation, crash or ambiguous errors retain pending bytes. A valid broker receipt clears the slot in a second durable snapshot, retaining the high-water sequence. `retry_pending` requires an explicit decision after an attempted submission; it resends identical bytes and ID, not a newly allocated sequence. Broker deduplication has a finite window and cannot establish payload equality or exactly-once processing. The caller must reconcile ambiguous outcomes and ensure idempotent application effects; replay after dedup expiry can duplicate events. This API does not automatically retry, skip events, or acknowledge input sources. The caller owns stable namespace uniqueness, private directory integrity, backups without rollback, source replay and retention. Losing or rolling back producer state requires a fresh producer identity; no protection against malicious modification or rollback of a valid snapshot is claimed. No distributed ownership or engine integration is provided.

## Validation

Unit tests cover exclusive ownership, exact recovery, ambiguous attempt refusal, explicit retry, invalid receipt, high-water persistence, damaged/missing state, scope mismatch and failed commit. Existing isolated real-server Rust qualification is extended with a receipt deliberately lost after the broker accepted the event, rebind of the outbox, explicit retry returning the duplicate receipt, and monotonic allocation after reopening. Local formatting, locked metadata and diff validation pass; local compilation requires the missing cc linker. Hosted CI must pass before qualification is claimed.


## Private journal leaf qualification (#522)

The lock and committed snapshot must be regular, singly linked files owned
by the effective user with mode 0600. Open descriptors without following
symlinks or blocking on FIFOs; verify the named lock inode and reject
observed snapshot size, timestamp or identity changes during bounded reads.
Normal owner drop explicitly unlocks even if a concurrent fork briefly
retains a duplicate description. Unsafe snapshots do not authorize staging
cleanup. Existing files with broader permissions are refused; inspect and
reconcile them offline before any repair. The local parent directory and
ancestors must remain trusted and immutable to other writers. This is not
adversarial directory fencing, crash-proof ownership or distributed locking.
