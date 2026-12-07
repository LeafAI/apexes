# Explicit retained-publication reconciliation

Issue #240. This extends the opt-in Unix-local producer outbox, not the
default in-process market-event bus or the live trading engine.

## Problem and boundary

The publisher can lose its acknowledgment after the broker stores the event.
The outbox durably marks an attempt before submitting immutable bytes and
keeps those bytes on an ambiguous result. The normal explicit retry is
dangerous after the broker deduplication window: identical message IDs can
be stored more than once, and a duplicate acknowledgment does not prove
payload equality. Operators need an alternative that performs no new publish.

The new method is deliberately not an automatic restart policy. An operator
or explicitly configured caller selects the exact stream sequence from
independent incident evidence, in the original authenticated broker account
and original stream, with the original outbox locked. A producer sequence,
consumer cursor, or most-recent message is not a valid substitute for a
selected broker stream sequence.

## API

Call `ProducerOutbox::reconcile_pending_retained(&publisher, stream_sequence)`.
The publisher must have an explicitly configured client and bounded deadline.
The outbox does not accept caller-supplied verification results, a generic
receipt, a payload hash alone, or a message ID as proof.

1. Verify journal lock, exact committed bytes and snapshot identity.
2. Refuse zero, missing pending state, and pending state with no attempted
   marker, before contacting the broker.
3. Retrieve the named stream, validate the existing durable-stream admission
   policy and fetch exactly the requested raw stream sequence from the leader.
   Do not provision a stream, enumerate messages, or read through a consumer.
4. Require matching broker stream sequence, exact subject, singleton
   Nats-Msg-Id and Nats-Expected-Stream headers, and exact pending bytes.
5. Reverify the journal and atomically clear the pending slot with the normal
   fsync/rename protocol. Preserve the producer high-water mark.
6. Return distinct `RetainedPublication` evidence, not a publish receipt.

The success describes point-in-time retained-byte equality only. It does not
prove historical uniqueness, original attempt attribution, retention beyond
the observation, future availability, consumption or any strategy effect.
A matching message can coexist with conflicting or duplicate entries.
The caller must independently establish stream/account identity and reconcile
consumer/application state. Do not reset a producer namespace or infer
whether other messages exist.

## Failure and recovery

- Refused: no lookup was authorized. Reopen a journal with uncertain continuity.
- Unverified: broker error, timeout, missing message, incompatible configuration,
  or a mismatch. No cleanup, no publish. Preserve the original attempted
  bytes. Absence does not prove rejection.
- CleanupUncertain: selected retained bytes were observed but local cleanup
  was not confirmed. Preserve the reported observation and reopen the
  original journal before deciding what to do next. The in-memory handle
  is poisoned, including when the precommit continuity check refuses cleanup.

Cancellation during the lookup leaves the attempted snapshot intact; cleanup
has no asynchronous suspension point. The method does not retry automatically
or acknowledge consumers. Existing first-publish and explicit retry behavior
is unchanged; callers may choose retry only after reconciliation and with
idempotent consumers.

## Qualification

Unit tests exercise identity/coordinate/byte and singleton-header validation,
refusal before lookup, preserving pending bytes on negative observation,
cancellation, monotonic reopen, and persistence/continuity failures.

The pinned NATS qualification injects a lost receipt after actual broker
acceptance, waits beyond the dedup window, adds a conflicting same-ID message
and other unrelated entries in a shared stream, checks refusal for wrong
selections without changing broker message count or local state, then selects
the original exact entry and resumes monotonic publication. Another test
refuses missing and incompatible streams even when exact bytes are present.
Run through `scripts/check_jetstream.sh --rust`.

These are isolated process/broker and local filesystem tests, not multi-host,
physical power-loss, or production acceptance evidence.
