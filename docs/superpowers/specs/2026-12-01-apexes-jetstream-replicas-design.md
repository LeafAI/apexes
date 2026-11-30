# Three-replica JetStream process failover (8.3, issue #240)

Extend the pinned single-node real-server experiment with a three-node
cluster on one host, using six distinct loopback ports, independent
temporary file stores, a random client token, and isolated child processes.
Create a file-backed, limits-retained stream with three replicas and a
three-replica explicit-ack pull consumer. Wait for all replicas to report
current before publishing. Confirm a durable acknowledgment and leave
a later message unacknowledged. Kill the elected stream leader process,
connect explicitly to a surviving node, wait for a new leader, and verify
that the acknowledged message is not replayed, the outstanding message
is redelivered with its original stream sequence, the original publish ID
is deduplicated, and a fresh publish succeeds. Restart the killed process
with its original temporary store, wait for all replicas to report current,
and replay the entire retained stream from a fresh consumer.

All operations have bounded timeouts; cleanup terminates only spawned
children. The same pinned server/client binaries as the original probe
are used. No existing endpoint or store is used. This is same-host
process-failure qualification, not multi-host deployment, network partition,
power-loss durability, exactly-once processing, client auto-reconnect,
production latency or application adapter validation.

## Local evidence

On 2026-12-01 (Asia/Seoul), the racknerd runner executed the pinned
NATS 2.15.3 / nats-py 2.17.0 probe successfully. The initial startup
returned the explicit placement error 10005 before all peers were
discovered; a bounded retry is used only for that definitive rejection.
The successful run killed node-1, elected node-0, preserved the durable
ack floor and unacknowledged stream sequence, deduplicated the original
publish ID and replayed [1, 2, 3] after all replicas became current.
The existing CI check now runs both single-node and replica probes.
