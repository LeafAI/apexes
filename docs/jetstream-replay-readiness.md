# Isolated JetStream post-heal replay qualification

Follow-up #424 to #240. The partition drill previously failed after the
three-node topology healed, with JetStream reporting explicit service
unavailability during replay-consumer creation or the first pull.
Current stream and existing consumer replicas alone do not establish
readiness of a newly allocated durable.

The drill retains all existing quorum, deduplication, redelivery, ack
floor, packet-drop, and exact replay sequence/payload assertions. It
creates the same named replay durable, waits for its own three current
replicas, checks the expected explicit-ack/all-delivery configuration and
initial ack state, then pulls and acknowledges exactly three messages.

Only post-heal replay creation and single-message pulls may retry an
explicit 503/10008 API rejection. For pulls only, the pinned nats-py
2.17.0 typed ServiceUnavailableError with absent code fields represents
the explicit 503 status header. All other errors and timeouts propagate.
Each operation is limited to eight attempts and a 15-second monotonic
deadline, with bounded exponential delays. Publish and ack operations
are not retried. The overall drill retains its existing 150-second
deadline. The receipt records the number of post-heal retries; exhaustion
or any violated assertion fails the drill.

Seven unit tests exercise transient and persistent rejection, other API
errors, explicit pull status, ambiguous timeout, deadline exhaustion,
and a bounded in-flight operation. They run with the checksum-pinned
client in scripts/check_jetstream.sh.

Local qualification with checksum-pinned NATS 2.15.3 and nats-py 2.17.0
passed in three isolated Linux network namespaces. It observed 49
dropped packets, exact replay [1, 2, 3], and zero post-heal retries.
The unit tests, rather than that successful broker run, exercise the
retry paths deterministically. Hosted CI remains required. This is a
test-harness readiness fix, not a change to production transport or a
claim of physical multi-host qualification.
