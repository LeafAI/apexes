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

## Selected baseline evidence review

The ordinary single-host qualification now checks the four successful
synthetic JSON outputs together: baseline replay, three-replica failover,
network-scoped streams, and ACL isolation. The offline reviewer also
accepts explicitly selected receipt paths and their trusted SHA-256
digests, together with the original example directory:

```sh
python3 -B scripts/review_jetstream_baseline.py \
  --example-root /path/to/retained/jetstream-examples \
  --baseline /path/to/baseline.json "$BASELINE_SHA256" \
  --replicas /path/to/replicas.json "$REPLICAS_SHA256" \
  --scopes /path/to/scopes.json "$SCOPES_SHA256" \
  --acl /path/to/acl.json "$ACL_SHA256"
```

All four receipt roles are mandatory; a digest must come from a separately
trusted selection, not from an arbitrary replacement file. CI derives
the digests from fresh successful outputs for compatibility testing only.
The reviewer enforces closed receipt fields, pinned component versions,
strict typed assertions, exact replay sequence, and distinct known
failed/elected replica leaders. The scope and ACL summaries must reference
the identical nine example digests. All eight JSON example contracts are
validated, and the expected number of negative permission cases is
recomputed from both scoped denial matrices (100 for the current
contract). A count alone does not establish individual denial events.

The account include is checked for exact selected bytes and UTF-8 with
no NUL bytes, not interpreted as a NATS policy. The actual broker drill
remains responsible for validating permission semantics. The verifier
holds all four receipt descriptors and nine example descriptors through
the semantic checks and final streaming content/identity checks. It
refuses linked, missing, replaced, or modified selections; this is not an
atomic filesystem snapshot or protection against a hostile local host.
Use private, quiescent evidence directories. No service is started by
the offline verifier. A positive report is not attestation of producer
authenticity, independent execution, physical multi-host recovery,
production sizing, or permission to deploy. Partition and remote TLS
receipt review remains a separate exercise; issue #240 stays in progress.

## Abrupt single-broker process recovery (#240)

The additional synthetic drill uses a private loopback-only single broker,
a token, a temporary file-backed store, two filtered durable consumers,
explicit acknowledgement and bounded limits. It kills the owned broker
process twice with SIGKILL **before** closing the client, checks the
actual exit signal and restarts the same store without reprovisioning.

Before the first kill, three interleaved market/audit messages have been
published, two acknowledged and market stream sequence 3 left pending.
The recovery checks retained cursor boundaries, deduplication of selected
prior IDs, exact redelivery of sequence 3, independent audit progress,
max-ack-pending backpressure and successful acknowledgement of subsequent
events. The second kill occurs after all five events are acknowledged.
Recovery verifies both original durable cursors, absence of further
selected deliveries, duplicate publish acknowledgements, full capacity
refusal and an independent new consumer replay of sequences 1–5,
including exact fixture bytes and identity headers.

**Important observed limitation:** during initial local development, a
zero-delay SIGKILL following the broker's acknowledgement and consumer
info observation recovered a market ack floor of 0 instead of 1,
with one ack pending and one unconsumed message. Broker acknowledgement
confirmation is not a guarantee that the latest consumer cursor survives
immediate process termination. The positive drill therefore deliberately
allows at least 500 ms of monotonic quiescence before each kill; this
interval is recorded in nanoseconds. This is a selected test condition,
not an fsync barrier, a recommended production sleep or a durability SLA.
The durable application must still handle duplicates idempotently.
The drill never asserts immediate-crash durability or exactly-once effects.

Run with the existing pinned versions:

```sh
PYTHONPATH=/path/to/pinned/site python3 -B scripts/qualify_jetstream_crash.py \
  --nats-server /path/to/pinned/nats-server > crash.json
PYTHONPATH=/path/to/pinned/site python3 -B scripts/review_jetstream_crash.py \
  --root /path/to/receipt-directory --sha256 "$SELECTED_CRASH_SHA256"
```

Retain the selected digest independently. The offline review checks the
closed receipt schema, exact fixture message identities and hashes,
cursor states, replay ordering, delivery counts, duplicate acknowledgements
and quiescent boundaries. It pins the receipt descriptor through final
rehash. It does not independently execute the broker or attest to the
producer. CI checks the actual synthetic receipt against its freshly
computed digest to exercise compatibility, not independent provenance.
No power-loss, disk failure, arbitrary crash timing, physical multi-host
durability, external deployment or production authorization is qualified.
