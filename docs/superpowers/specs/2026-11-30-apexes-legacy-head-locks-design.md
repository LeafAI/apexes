# F04.05 — Legacy startup and plain checkpoint publication locking

Legacy bound startup and plain checkpoint CAS previously inspected absent
checkpoint records without excluding independent database writers. An empty
head has no row lock to protect its absence. Before correction, the new
plain publication test accepted an independently held claim-table writer
lock. This is an admission predicate protection change, not a new recovery
mode or a restriction on legacy execution history.

Both paths use the bounded claim-table and terminal-boundary locks, lock the
head table against writers, verify the bound owner/head and acquire batch
locks before accepting absence. Legacy startup still refuses existing claims
or heads; unbound legacy behavior is unchanged. Plain CAS retains its existing
predecessor validation, exact idempotent retry, synchronous commit and claim
semantics. The write helper consumes the already locked head without reading
it twice. No publication retry authority or repeatable recovery is added.

The PostgreSQL regressions independently hold each of five checkpoint table
writer locks. Managed legacy admission refuses before callbacks, faults the
health gate, leaves no claim or head, and succeeds in a fresh session after
release. Plain CAS refuses with both empty and populated heads, preserving
exact prior state. All five OMS checkpoint tests, the legacy contention test,
six atomic tests, four opening tests and the one-time restore regression
passed locally on Rust 1.99.0. Strict OMS/live-trading all-target Clippy,
formatting and diff checks passed. Hosted CI and independent review remain
required. Arbitrary concurrent DDL and changes after the transaction are not
covered; detached inspection and other competing schedules remain review items.
