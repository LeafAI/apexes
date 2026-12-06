# Durable JetStream pull consumer (8.3, #240)

`JetStreamConsumer::bind` accepts an explicitly configured NATS client, durable scope, consumer name and 2–30 second deadline. It does not create resources. It validates file-backed bounded limits retention, discard-new and a durable pull subscription with exact subject, explicit ack, deliver-all, one pending ack, unlimited redelivery and an ack wait of at least one second. Configuration is checked at bind time. The caller owns exclusive consumer use, retention sizing and configuration stability.

`next` pulls one delivery within the deadline and verifies stream and consumer metadata, single-valued identity headers, subject and canonical versioned event. An empty batch does not establish completeness. A returned delivery borrows the consumer mutably and exposes event, producer sequence, stream sequence and delivery count. Dropping it leaves it unacknowledged. `ack` consumes it and awaits broker confirmation. The caller must durably and idempotently commit processing before acknowledging; timeout is ambiguous. Invalid data is not acknowledged. Retention expiry remains possible, and invalid data may block progress until operator resolution. No distributed ownership lease, ack-wait extension, application retry or exactly-once processing is provided.

## Verification

The existing isolated real-server Rust integration test is extended to check incompatible and missing consumer refusal, unacknowledged redelivery after rebind, confirmed ack, retained ack floor and invalid identity left unacknowledged. The CI gate remains `scripts/check_jetstream.sh --rust`. Formatting, locked metadata and diff checks pass locally; missing `cc` prevents local Rust compilation. Hosted CI must qualify this increment. Durable producer state and application integration remain open.

## Direct stream admission and per-subject retention

Stream configuration is checked before looking up the durable consumer.
The stream must cover the producer's concrete subject, either explicitly
or by valid NATS token wildcards. Shared streams need not contain only that
subject. A finite per-subject message cap requires
`discard_new_per_subject`: stream-level discard-new alone does not prevent
eviction of the oldest message on a subject. Direct ingestion excludes
rollup headers, mirrors, sources and subject transforms. A finite consumer
`max_expires` must be at least the configured pull deadline minus one
second (the requested broker expiry); zero denotes no configured limit.

These checks are point-in-time admission, not a retention lease. They
do not prevent a privileged operator from deleting messages, changing
configuration, or reducing retention; max-age expiry still applies.
The caller must size retention for the required replay horizon and
reconcile producer sequence continuity. Shared stream sequence numbers
need not be contiguous within a producer's subject.

The isolated pinned-broker tests demonstrate that the unsafe per-subject
policy accepts a third publish while evicting the first, even below
global capacity. The safe policy rejects a new publish at the subject
cap, retains both original subjects' exact bytes, accepts an idempotent
duplicate, and supports independent filtered consumers and replay.
Additional checks cover rollup/missing-subject rejection and the finite
pull-expiry boundary. This does not qualify physical multi-host durability
or operator-controlled changes to stream policy.
