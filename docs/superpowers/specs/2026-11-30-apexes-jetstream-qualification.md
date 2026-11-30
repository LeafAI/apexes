# JetStream transport qualification (8.3)

Select NATS JetStream for the opt-in durable multi-topic transport.
The existing in-process MarketEventBus and WebSocket gateway remain
unchanged. A production adapter will need explicit stream identity,
versioned payload envelopes, consumer ownership and durable application
acknowledgment. No execution or order-routing integration is included.

## Reproducible experiment

Run `bash scripts/check_jetstream.sh` on Linux x86-64 with Python 3
and curl. It downloads pinned NATS server 2.15.3 and nats-py 2.17.0,
verifies release SHA-256 digests, extracts into a private temporary
directory and starts only an isolated authenticated loopback server
with a random token, port and file store. No external NATS endpoint
or existing data directory is accepted. The script terminates its
own child process and removes the temporary store after the test.

Qualification profile: file storage, one replica, limits retention,
discard-new policy, three messages maximum, one MiB maximum, one KiB
message bound, one-hour maximum age, 60-second publish dedup window;
separate durable pull consumers, explicit ack, one pending ack per
consumer, one-second ack wait, maximum five deliveries.
These deliberately tiny bounds are test settings, not production
sizing recommendations.

Verify publish acknowledgments and duplicate message-ID suppression,
capacity refusal rather than silent eviction, independent market and
audit topics, pending-ack backpressure, redelivery, and persisted
stream/consumer state across server restart. A new durable consumer
replays the three retained messages in stream sequence order.

## Evidence and limits

On 2026-11-30 the racknerd runner executed the real-server probe
successfully. All assertions passed: duplicate publish ID and capacity
refusal, topic isolation/backpressure/redelivery, retained acknowledgment
state and replay after graceful process restart; replayed sequences
[1, 2, 3]. A first run exposed two client timeout exception types; the
test was corrected to accept both for deliberate empty pulls and rerun.

The stream limits and finite dedup window do not guarantee permanent
retention or exactly-once application processing. This test does not
prove crash/power-loss durability, multi-node quorum/failover, TLS,
subject-level production authorization, network partitions, message
throughput or recovery of downstream state. Production sizing and
monitoring, Rust integration, replay/checkpoint protocol, operational
deployment and independent review remain separate gates. No live
exchange or existing bus was contacted.
