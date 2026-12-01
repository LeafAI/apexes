# JetStream routed network-namespace partition qualification

Feature 8.3, issue #240. Extends the same-host process-failure experiment
with a network failure rather than a broker process kill. The three brokers
run with independent file stores and separate Linux network namespaces, with
one veth link each to a fourth, isolated routing namespace. There is no
external network interface or route. The launcher must successfully unshare
the outer network/mount namespaces before any interface, route or nftables
operation. The topology refuses the PID 1 namespace or a namespace with
pre-existing non-loopback interfaces. Clients run in the isolated router
namespace and can reach each broker even when inter-broker forwarding fails.

## Failure and recovery

1. Create the same pinned three-replica file-backed stream and explicit-ack
   pull consumer as the process-failure probe. Wait for all stream and
   consumer replicas to be current. Publish two numbered messages, acknowledge
   the first and leave the second pending.
2. Find the elected stream leader. Install bidirectional forwarding drops
   on its veth edge, without touching client traffic or stopping a process.
   Wait for stream and consumer elections in the surviving majority.
3. Connect to the isolated node explicitly, disable automatic reconnect and
   attempt a new publish. Require that no successful receipt is returned.
   This failure alone does not prove that the attempted publish is absent.
4. Connect to the majority, verify exact redelivery of the unacknowledged
   second message, acknowledge it, verify the first ID deduplicates, publish
   and acknowledge a third. Require a nonzero drop counter and all three
   original broker processes still alive.
5. Remove only the experiment's forwarding rules. Wait for all three stream
   and consumer replicas to become current, with retained count three, ack
   floor three and zero pending acks. Replay from a fresh durable consumer
   and require exactly the original sequence/payload pairs 1–3, excluding
   the failed minority publish.

All nodes, stores and network interfaces belong to the isolated experiment.
The router has no connection to the host network, and shutdown terminates
only child processes spawned by the test. Namespace resources disappear when
the owning processes exit. Startup, operations and the experiment are bounded;
no failed isolation is treated as a skipped or passing test.

## Reproduction and evidence

Run `bash scripts/check_jetstream.sh --partition` on a Linux machine with
network namespace, veth and nftables support, iproute2/util-linux and root
or passwordless sudo. The normal non-privileged probe remains available
without this flag. Hosted lint runs `--rust --partition`, with the same
SHA-256-verified NATS server 2.15.3 and nats-py 2.17.0 downloads. The additional
qualification needs no external endpoint after dependency acquisition.

Local isolated qualification on the racknerd runner passed: three separate
broker namespaces, 61 dropped packets, no successful minority receipt,
surviving-quorum publish/dedup/redelivery, healed current replicas and exact
replay [1,2,3]. The isolated leader was node-1. Hosted CI must independently
verify the final batch. The test qualifies a routed partition and recovery
on one kernel; physical multi-machine deployment, independent host/power
loss, TLS/ACL configuration, load/latency sizing, arbitrary network faults,
execution-state checkpointing and live source completeness remain open.
