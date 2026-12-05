# 8.3 — Typed durable producer publication outcomes

Part of #240. The single-slot durable outbox already persists the exact
prepared event and an attempted marker before invoking its publisher.
The original API reports a string for both transport errors and local
journal errors. A caller cannot distinguish a missing broker receipt
from a validated receipt followed by failed local cleanup. This additive
interface preserves the distinction without altering submission order.

## API

ProducerOutbox::publish_pending_observed is the first-attempt API.
ProducerOutbox::retry_pending_observed is the explicit retry API. Both
return Result<ConfirmedPublish, PublishFailure>.

A successful ConfirmedPublish contains the producer sequence, whether
the caller selected explicit retry, and the original validated
PublishReceipt (stream, positive stream sequence and duplicate flag).
Success means the returned receipt matched the prepared event's expected
stream and the local pending-state removal completed. The producer
sequence remains the high-water mark after removal and across reopen.

The legacy publish_pending and retry_pending wrappers preserve the
original receipt and error-string interfaces. Both use the same new
state machine; no second transport call or retry loop is introduced.

## Failure classes and caller response

Refused indicates local admission refusal, such as no pending payload
or the wrong first-attempt/retry mode. No new transport call was made.
A prior attempt might still have reached the broker.

BeforePublishUncertain indicates a latched or newly failed persistence
operation before transport submission in this invocation. The phase is
PreviouslyPoisoned or MarkAttempt. Stop using the handle and explicitly
reopen the journal. A failed attempt-marker write may have changed the
disk snapshot even though this invocation did not submit a message.
A previously poisoned handle may have a prior confirmed publication.

PublishUnconfirmed contains the selected producer sequence and explicit
retry flag. The attempted marker has been durably retained, but a valid
transport receipt was not returned. This includes a mismatched stream or
zero stream sequence. Do not infer that the broker rejected the event.
The exact pending bytes remain available for explicit reconciliation.
The same payload may be retried only with the caller's explicit decision
and the existing retry method.

ConfirmationPersistenceUncertain contains a ConfirmedPublish with the
actual validated transport receipt and the local cleanup error. Preserve
that receipt and stop using the handle. Reopen and reconcile the committed
snapshot and the selected broker state before any retry. The pending
removal may already have been renamed into place even if directory sync
failed; reopening may show pending or no pending. The implementation does
not undo a publication, allocate another sequence automatically, or
assume that a retry is appropriate.

The error strings remain the same, including transport-supplied
diagnostics; the typed API does not add a guarantee that arbitrary custom
publisher errors are redacted. Do not log such errors as trusted
secret-free data. The confirmed receipt contains no payload bytes.

## Durability and cancellation boundary

The private, exclusive Unix journal, bounded snapshot, atomic rename and
sync requirements are unchanged. Only one pending event is allowed.
Before the first transport call the attempted marker is committed. An
explicit retry uses the identical retained bytes and message ID. A
validated receipt is necessary before clearing pending state.

Cancellation during the transport await yields no completed typed
outcome, but the durable attempt marker remains. A crash or cancellation
cannot be treated as proof of non-publication. The publisher is trusted
to return its actual observation; even a duplicate receipt is not proof
that the broker retained identical bytes or that its deduplication window
still applies. This is not independent source or execution attestation,
exactly-once external effects, multi-host disaster recovery or deployment
authorization.

## Verification

The local crate tests cover the persisted marker before transport,
successful first submissions, wrong admission modes, pre-publication
persistence failure, exact retry recovery, invalid receipts, cleanup
failure after first and retry confirmation, cancellation and legacy
wrapper compatibility. The existing broker-backed outbox worker checks
the typed lost-receipt outcome after actual broker acceptance and the
subsequent duplicate receipt. Those broker tests require their existing
isolated launchers; compilation alone is not a live broker test.
