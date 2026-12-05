# 8.3 — Typed durable commit and acknowledgment outcomes

Part of #240. The existing Unix-local inbox validates and durably
retains an exact event before acknowledging its broker delivery.
Previously the combined API reported a string error for either phase.
A caller could not distinguish an unconfirmed ACK after a successful
local commit from a rejected or uncertain local write without examining
the journal separately. The new opt-in API preserves this distinction.

## Consumer API

`Delivery::ack_observed()` performs the same bounded explicit double
ACK as the existing `ack()`. Its typed failures are:

- `DeadlineElapsed`: confirmation was not observed by the local deadline.
- `BrokerOrTransport`: the ACK operation returned an error.

Neither means the broker definitely did not apply the ACK. No negative
acknowledgment, automatic retry, or additional broker operation is issued.
The original `ack()` maps the same failure to its existing error text.

## Journal API

`ConsumerInbox::commit_and_ack_observed(delivery)` returns
`Result<CommittedDelivery, CommitAckFailure>`. A successful result means
the exact delivery is in the committed local journal and the broker
confirmed the ACK. The returned local coordinates include:

- whether this was Appended or AlreadyCommitted;
- the producer sequence;
- the broker stream sequence;
- the broker delivery count;
- the committed journal high-water mark.

The last field can exceed the producer sequence for an exact replay of
an earlier retained event. These coordinates are scoped to the bound
producer, stream and durable consumer. They are not global identifiers,
source-completeness evidence or independently verified broker history.

## Failure handling

CommitRefused means the journal rejected the requested delivery without
entering its uncertain-persistence state. The ACK future is never
polled. The existing refusal rules still include invalid identity,
sequence gaps, conflicting replays and capacity restrictions.

PersistenceUncertain means the journal has latched an uncertain
persistence outcome. Bytes may or may not have been committed. No ACK
is attempted; the caller must stop using this inbox and explicitly
reopen and validate the retained journal. An error from a previously
poisoned inbox is classified conservatively as uncertain.

AckUnconfirmed contains the same CommittedDelivery coordinates and a
typed AckFailure. Only the ACK confirmation is uncertain: the local
commit was successful. Do not roll back the journal, invent a new
producer sequence or assume the broker needs a retry. A later exact
redelivery can be validated and acknowledged without appending again.

The original commit_and_ack API maps the new result to the same
CommitOutcome or error string. The tail reader retains its existing
behavior; errors are terminal to that bounded observation and no new
event is exposed by the tail on an unconfirmed ACK.

## Cancellation and trust boundaries

Cancellation while awaiting acknowledgment does not produce a completed
typed result. It can leave a committed local event with an uncertain
broker outcome. Reopen/reconcile the durable prefix and the selected
consumer explicitly. Dropping a delivery does not implicitly ACK.
The caller must still ensure exclusive durable-consumer ownership,
private local storage, stable stream identity and sufficient retention.

The retained event is the local durable effect. These APIs do not
establish exactly-once effects for a strategy, exchange order or
external database. They do not authenticate independent execution,
qualify multi-host disaster recovery, or authorize deployment.

## Verification

Run the local regression suite with:

```sh
cargo test --locked -p apexes-message-bus
```

The unit tests exercise actual local journal appends and replay,
persistence refusal and reopening, and injected ACK completion, timeout,
transport error and cancellation. The two broker-backed worker tests
also assert the typed coordinates for real deliveries and redeliveries.
Those workers require their existing isolated broker launchers; merely
compiling the tests is not execution of a failover drill.
