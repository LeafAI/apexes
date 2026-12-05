# 8.3 — Bounded retained-prefix reads and streaming journal verification

Part of #240. The preceding opened-journal continuity guard verifies the
entire committed snapshot before exposing retained data or performing
local effects. Reading a selected prefix one event at a time repeats that
full verification for every event. This batch preserves continuity
admission while reducing redundant serialization and verification work.

## Exact committed byte image

After create, open or successful persistence, retain the exact validated
canonical snapshot bytes along with the opened file stamp and parsed state.
The existing canonical JSON requirement on reopen is unchanged. A
successful append, stage, attempt marker or pending-state removal replaces
the byte image and stamp together; a failed persistence operation does not
publish a new in-memory image. Exact replays and refused admissions leave
the retained image unchanged. A poisoned handle still requires reopening.

Continuity verification uses an 8192-byte scratch buffer to compare all
bytes from the private, bounded descriptor against the retained image,
including a final EOF check, before rechecking descriptor and path
identity. It does not serialize the parsed snapshot on each read or
allocate a second full snapshot for the comparison. All previously
required file ownership, permissions, link count, stamp, lock and
directory trust assumptions remain. Initial open and persistence still
parse/serialize and verify the canonical committed snapshot as required.

This trades one extra retained byte image per open journal (up to the
existing two-MiB producer or eight-MiB consumer ceiling) for less
transient allocation and repeated serialization. No shared cache,
background worker, new dependency or wire-format change is introduced.

## Explicit prefix operations

ConsumerInbox::read_prefix(count) reads exactly the selected prefix,
failing if the committed prefix is shorter. ConsumerInbox::
read_prefix_up_to(limit) reads the available prefix up to the bound,
including an empty vector for an empty committed journal. Both bounds
must be between one and 1024. Results are owned decoded events in
producer sequence order. The whole committed snapshot is checked
before and after decoding, even if only one event was requested.
A changed unselected suffix is therefore not ignored. There is no
partial successful return on refusal.

A successful batch uses two full snapshot comparisons regardless of
selected row count, rather than one per event. The count is tested by
thread-local test instrumentation, not inferred from wall timing.
The additional read is deliberate even for a one-event batch. Existing
single-event and high-water accessors retain their continuity semantics.

The engine's finite inbox selection uses the exact batch operation.
The paper-tail preflight uses the available batch operation bounded by
the existing selected target; it still validates that every returned
event has a supported type. Neither preflight changes the tail cursor
or sends an acknowledgment. Subsequent tail events and durable effects
continue to recheck journal continuity. A returned batch is a detached
local observation, not permission to bypass future admission.

## Boundaries and qualification

The private-directory and local filesystem trust model is unchanged.
Neither buffering nor rechecking creates an atomic read lease against
a concurrent hostile writer, authenticates reopened history, ensures
gap-free market data, or proves exactly-once external effects.
This optimization covers bounded local finite reads and preflight,
not sustained broker throughput, multi-machine operation or network
backpressure qualification.

Tests cover exact/incomplete/available prefix semantics, ordering,
bounds, empty journals, constant verification count, changed suffix,
replacement, lock loss, detached result, streaming chunk boundaries,
byte mismatch independent of timestamp, retained image refresh and
failure behavior. The engine fixture uses synthetic canonical local
bytes only. Broker-backed tests remain opt-in. No live multi-host
qualification is asserted.
