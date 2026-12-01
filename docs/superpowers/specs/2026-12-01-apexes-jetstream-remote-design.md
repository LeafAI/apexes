# Routed TLS, role ACL and durable client reconnection qualification

Feature 8.3, issue #240. This extends the separately qualified replica,
network-partition, TLS and account-role increments; it does not deploy
production infrastructure. The finite companion connection policy sends a
PING every two seconds instead of the pinned client's sixty-second default,
so silent peer loss can be detected within a substantially shorter recovery
budget. The existing explicit TLS pool, certificate validation, bounded
connection attempts, and ignored server discovery remain in force.
Application publish/pull/ack deadlines remain independent of transport
reconnect. A lost receipt is still ambiguous; reconnect is not authorization
to retry a publication or roll back a committed inbox prefix.

## Isolated topology and TLS configuration

`scripts/jetstream_namespace.py` retains its previous forward-only
partition behavior and adds a client-cut mode that drops both input and
output packets on the selected broker's router-facing veth. It changes only
the fresh outer network namespace, not any host firewall or route. Healing
flushes only the three private test chains. The namespace holders, broker
processes, private stores and temporary credentials belong to the experiment.

`scripts/jetstream_tls_cluster.py` creates three distinct routed broker
namespaces with independent stores and certificates containing their exact
private test IPs as SANs. A disposable CA signs the leaf certificates.
Client links require TLS with CA and IP verification; broker routes use
mutual TLS with the same test CA. The cluster advertises no alternative
client addresses. The checked-in TESTNET/MAINNET account ACL include is
applied to each broker with six synthetic, independent secret values.
No actual exchange, public server, or operator credential is used.

The pinned Python harness provisions the two checked-in deployment scopes
with three replicas for both the stream and its durable pull consumer.
It chooses the elected testnet stream leader and connects capture and inbox
clients to that exact broker first, with an explicit three-endpoint pool.
The admin connection on a surviving broker independently observes stream
and consumer state. Mainnet's stream is a foreign-account isolation control.

## Recovery scenario

1. Publish the first two versioned market events; confirm ACK for the first
   and leave the second outstanding.
2. Partition the elected leader from both its broker peers and the original
   client connections. Require nonzero forwarding and client-path packet
   drop counters while all broker processes remain alive.
3. Require a surviving stream and consumer quorum with retained sequence
   state. The two original clients must automatically reconnect to a
   different pool member; no replacement connection or manual reconnect.
4. Require redelivery of the second event, confirmed acknowledgment, a
   duplicate receipt for the exact first event, a fresh third publish and
   confirmed acknowledgment. Reject publication to the other account after
   reconnection; the account admin must not see its stream.
5. Heal, verify three current stream and consumer replicas, ACK floor 3,
   zero pending acknowledgments and exact replay of all three payloads.
   The independent replay durable is provisioned before fault injection;
   wait for its own replica convergence, complete pending prefix and zero
   ACK floor before replay, then require its confirmed ACK floor and zero
   pending deliveries. Independently verify the healed mainnet stream
   is still empty. No post-heal metadata mutation is required.

The local NATS 2.15.3 / nats-py 2.17.0 experiment succeeded: isolated
node-0, 126 forwarded packet drops and 64 client-path drops, original
clients reconnected, cross-account publish denied, replicas current and
replay sequences 1–3. These are observed test values, not required counts.

## Actual Rust runtime qualification

The CI entrypoint compiles the dedicated ignored
`jetstream_remote::remote_tls_partition_worker` integration test without
privileges and runs only the compiled test executable inside a separately
created namespace topology. It uses the real shared ConnectionConfig,
JetStreamPublisher, JetStreamConsumer, ProducerOutbox and ConsumerInbox.
The orchestrator provides ephemeral scoped credentials, the exact TLS
pool, CA and two bounded phase markers. There is no admin credential in
the worker settings.

The worker commits event 2 locally before its broker ACK, drops and reopens
the private journals after the partition, retains the original client and
consumer objects, waits for both to reconnect, verifies redelivery returns
AlreadyCommitted and sends the confirmed ACK. It validates deduplication,
foreign scope publish failure, new publication, no pending outbox,
and the complete three-event inbox. The independent orchestrator verifies
healed replica state, byte-exact broker replay, and empty foreign-account
stream. A worker that exits without its readiness marker cannot pass.

Run `bash scripts/check_jetstream.sh --rust --partition` in a disposable
Linux CI environment with openssl, ip, nftables, unshare and the permitted
namespace capabilities. The test cannot silently fall back to the host
network namespace. Local Rust compilation remains blocked by the runner's
missing native linker; hosted CI must confirm actual Rust behavior.

These tests qualify routed same-kernel network isolation, not separate
physical hosts or production WAN behavior. Production multi-host
deployment must still validate independent persistent disks, time/latency
bounds, actual firewall and certificate provisioning, failure recovery
and operational resource limits. Feature 8.3 remains In progress.


The first hosted run passed the Python and actual Rust recovery workers,
but post-heal creation of the verification consumer returned JetStream
503/10008 while metadata leadership recovered. The verifier now provisions
that durable before the fault, observes its readiness and ACK state
independently of the runtime durable, and leaves post-heal management
read-only. This preserves byte-exact replay and convergence assertions
without retrying an ambiguous administrative mutation.


A second hosted run exposed the Python transport's graceful TLS shutdown
delay on a silent blackhole: pinned nats-py awaits asyncio's default
30-second SSL shutdown deadline before redialing. Its independent
reconnect observation now allows up to 50 seconds after quorum
observation, requires a nonzero reconnect count and an explicit surviving
endpoint, and retains all delivery and ACL assertions. The actual Rust
worker and production ping/reconnect configuration are unchanged.
On failure the private network is healed before bounded concurrent
client cleanup, so TLS shutdown does not hide the initiating assertion.


A subsequent hosted run reached healed replica metadata but timed out
on a replay pull while consumer leadership was changing. The independent
replay verifier now permits at most four eight-second pulls per expected
sequence (still within the overall 180-second qualification deadline).
Only a timeout with no returned delivery is retryable; an unexpected
sequence or payload, other error, or failed confirmed ACK remains fatal.
It rechecks the original runtime stream and consumer convergence and
zero pending deliveries after replay. The application publish, pull,
ACK and reconnect policies are unchanged.
