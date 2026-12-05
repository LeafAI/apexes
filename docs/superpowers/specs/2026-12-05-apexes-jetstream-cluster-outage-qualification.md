# 8.3 — Complete three-replica JetStream process outage

## Selected scope

The existing single-leader failover drill preserves a running quorum,
and the separate single-node crash drill verifies recovery with a
measured quiescent interval. This drill complements both: all three
isolated same-host NATS processes are abruptly terminated, then the
same configurations and per-member stores are reopened. No running
quorum, replacement stream or replacement durable consumer is used
during recovery.

The fixture uses pinned NATS 2.15.3 and nats-py 2.17.0, six distinct
loopback ports, a disposable token, a bounded file-backed stream
with three replicas, and an explicit-ack durable consumer with three
replicas. The fixture starts no real Apexes service and accesses no
external broker.

## State and evidence

1. Publish three messages with explicit stream and message identity.
2. Acknowledge the first two synchronously, leave the third
   unacknowledged, and require the exact retained stream count,
   consumer cursor and all stream/consumer members current.
3. Measure at least 1,000 ms of quiescence, send SIGKILL to all three
   children before waiting for any exit, and require every original
   process to exit by SIGKILL. Measure signal dispatch separately.
4. Restart every member against its original store. Before publishing
   or provisioning anything, require the retained count, cursor,
   pending count, stream/consumer configuration and all three members
   current again.
5. Verify deduplication of messages 1 and 3, redelivery of message 3
   with the original bytes and identity, and fresh publication and
   acknowledgement at sequence 4. Require the original durable
   consumer to be exhausted.
6. Create a separate three-replica replay consumer, read the four
   exact ordered payloads, acknowledge them and require its cursor
   to converge on all replicas.

The receipt records each selected boundary, elected leaders and
current follower identities, publication sequence/deduplication,
message identity and payload digests, and the measured quiescence
and termination records. Offline review refuses incomplete or
duplicated members, non-SIGKILL termination, mismatched counts,
cursors, payloads, replay order and unsupported qualification claims.
It uses a bounded descriptor-pinned receipt selected by SHA-256.
The review proves the recorded contract, not independent execution
or authenticity of the receipt.

## Reproduce

Use the existing pinned qualification harness:

```bash
bash scripts/check_jetstream.sh
```

To run only the new drill with the same pinned tools:

```bash
export PYTHONPATH=/path/to/pinned/nats-py-site
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_jetstream_cluster_outage.py
mkdir evidence
python3 -B scripts/qualify_jetstream_cluster_outage.py --nats-server /path/to/pinned/nats-server > evidence/outage.json
python3 -B scripts/review_jetstream_cluster_outage.py --root evidence --sha256 "$(sha256sum evidence/outage.json | cut -d ' ' -f 1)"
```

The CI harness checks the exact successful output using its calculated
digest to exercise producer/reviewer compatibility. An independent
reviewer must select the expected digest separately.

## Limitations

The one-second quiescent interval is not an fsync or durability barrier.
This is a complete process outage after that selected interval, not
a zero-delay crash, actual simultaneous power failure, disk failure,
physical multi-host outage, partition, or production recovery SLA.
Recovery and deduplication are verified only for the fixed selected
messages and broker configuration, within the configured deduplication
window. The test does not establish a general exactly-once guarantee
or authorize deployment. Issue #240 remains in progress.
