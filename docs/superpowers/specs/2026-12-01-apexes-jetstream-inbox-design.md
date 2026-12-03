# Durable consumer inbox (8.3, #240)

`ConsumerInbox` is an explicitly created/opened Unix-local journal for one stable `DurableScope` and pre-provisioned durable name. It starts at producer sequence 1 and retains a contiguous prefix of exact canonical payloads, up to 1024 events and an 8 MiB serialized snapshot. It uses the same local filesystem assumptions as the producer outbox: private pre-existing absolute directory, exclusive cooperating OS file lock, file fsync, atomic rename and directory fsync. Recovery checks the full prefix, exact scope and durable name, version and canonical snapshot before removing uncommitted staging. An I/O failure poisons the handle until reopen. Missing state is never implicitly reinitialized. No pruning or automatic retention eviction; full capacity refuses new events rather than acknowledging lost data.

`commit` accepts a validated `Delivery` from the matching consumer. It compares exact bytes for earlier sequences and returns `AlreadyCommitted` only for exact matches. Sequence gaps, conflicting replay, invalid identity and capacity errors do not acknowledge. `commit_and_ack` persists a new event (or verifies the exact prior durable commit) before sending broker double-ack; ack failure leaves the committed prefix intact. Recovery can re-read committed events by producer sequence using `event`, and `high_water` reports the latest contiguous commit. The returned outcome distinguishes new append and replay. The journal is itself the only durable application effect: it does not atomically commit arbitrary external orders, databases or engine effects. Caller must ensure stable producer/stream/consumer namespace, local state integrity, no rollback, exclusive consumer ownership, retention long enough for replay and downstream idempotency. A gap may indicate expired/missing upstream events; it cannot be repaired by skipping. No exactly-once external effect, distributed ownership or automatic migration is claimed. Snapshot writes are synchronous and bounded; high-rate production requires a separate scalable retention and processing design.

## Verification

Unit tests cover exact replay after reopen, conflicting payload, missing sequence, wrong consumer, exclusive ownership, corrupted/missing state, staging failure recovery and full-prefix refusal. The existing real-server Rust test commits the first delivery, drops the inbox and consumer without acknowledging, reopens both, verifies exact redelivery without another append, and obtains confirmed ack; subsequent rebind sees no delivery. Local formatting, locked metadata and diff checks pass. The runner lacks the cc linker, so hosted CI must compile and execute these tests before qualification is claimed.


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
