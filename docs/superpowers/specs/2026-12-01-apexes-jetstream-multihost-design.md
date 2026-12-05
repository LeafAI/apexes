# External JetStream qualification deployment (8.3 / #240)

## Scope and admission

This is an opt-in synthetic qualification, not production infrastructure.
Use three disposable Linux hosts with distinct, explicitly assigned RFC1918
IPv4 addresses and a fourth operator/client host. Confirm they are separate
machines/failure domains (not containers or network namespaces on one host);
record the host inventory and operator attestation separately. Do not run this
against an exchange, existing NATS account, existing store, or public endpoint.
The machine-readable evidence deliberately never asserts physical independence.

The generator creates one run-scoped cluster, one short-lived private CA,
three distinct IP-SAN certificates with route mutual TLS, six randomly generated
credentials, independent testnet/mainnet accounts (synthetic fixtures only),
explicit client endpoints with discovery disabled, and separate broker stores.
The CA signing key is temporary and is not distributed. The private bundle
contains secrets: transfer each directory only to its designated user over
an authenticated encrypted channel; never commit, archive publicly, or upload
the bundle as a CI artifact. No external machines are provisioned automatically.

## Procedure

Use the same checked-out revision and pinned NATS 2.15.3 and nats-py 2.17.0
on the designated hosts. The pinned Linux amd64 release hashes are in
`scripts/check_jetstream.sh`; verify distribution integrity before use.
Install the Python client in an isolated environment. The following addresses
are examples only; replace them with the actual private addresses of the
three dedicated hosts. Ensure clients can reach TCP 4222 and the three
brokers can reach each other on TCP 6222. Deny unrelated ingress and keep
the broker and verifier directories owner-only (0700) and private files 0600.

```sh
python3 -B scripts/jetstream_external_bundle.py \
  --output /absolute/private/new-run 10.33.1.2 10.33.1.6 10.33.1.10
```

Distribute only node-0, node-1 and node-2 to their respective hosts, and
verifier to the operator. Never share a broker private key with another node.
Use a dedicated unprivileged account and foreground terminal for each
broker. For node-0, for example:

```sh
python3 -B scripts/jetstream_external_node.py \
  --directory /absolute/private/node-0 --node node-0 \
  --nats-server /absolute/bin/nats-server --check
python3 -B scripts/jetstream_external_node.py \
  --directory /absolute/private/node-0 --node node-0 \
  --nats-server /absolute/bin/nats-server
```

Repeat for node-1 and node-2 with their own bundles. The launcher checks
the manifest, private files, exact checked-in ACLs, generated configuration
and server version. It refuses an existing store on first start, holds an
exclusive local lock, and passes only the synthetic credentials and minimum
environment to NATS. Do not manually edit the config or reuse the bundle.
Run all subsequent commands on the separate client host.

```sh
python3 -B scripts/qualify_jetstream_external.py \
  --directory /absolute/private/verifier --preflight
cargo test -p apexes-message-bus --locked --test jetstream_remote \
  --no-run --message-format=json
```

Use the absolute executable from the compiler-artifact JSON record whose
target name is jetstream_remote and profile.test is true (as in the pinned
CI script). Preflight checks authenticated TLS identity, exact run-specific
cluster and version, distinct broker IDs, no discovered pool and empty
accounts on all three addresses before any stream mutation.

Prepare all three operator terminals before launching the verifier:

```sh
python3 -B scripts/qualify_jetstream_external.py \
  --directory /absolute/private/verifier \
  --rust-test /absolute/path/to/compiled/jetstream_remote-TEST_HASH
```

1. The verifier provisions R3 synthetic streams and durables, starts the
   actual Rust publisher/consumer/outbox/inbox worker on the client host,
   and confirms the first event is acknowledged and second committed but
   pending. It prints the elected broker name.
2. **Only** stop that dedicated foreground broker when prompted (Ctrl-C in
   its terminal or SIGTERM to that exact verified process). Do not stop
   other processes or manipulate host networking. The verifier requires two
   failed TCP connection attempts and surviving stream/consumer leadership,
   then allows the original Rust clients to continue. The broker must stay
   down until the verifier prints the restart prompt. Operators must be
   prepared to act immediately; the Rust worker has its existing 65-second
   readiness deadline and the external observer has bounded phase deadlines.
3. Restart the same broker with the same private directory and binary,
   adding `--restart` to its original launcher invocation. Do not remove
   or recreate its store. The verifier requires a new server ID, convergence,
   exact retained bytes for sequences 1–3, confirmed ACKs, zero pending
   deliveries and foreign-account invisibility/emptiness.
4. Only success writes `qualification-evidence.json`, with the run ID,
   distinct broker identities, restarted identity, observed replay and
   explicit physical-host attestation requirement. Preserve this result
   and operator inventory/stop/restart records with the tested revision.
   Treat the report as internal (it contains private topology addresses).
   No credential, private key or raw environment is part of the report.

A failure is terminal. Restore only the dedicated stopped broker if needed,
stop all three dedicated instances, retain redacted diagnostics, and generate
a fresh bundle for another run. Do not reset or replay an ambiguous test
against an existing store. Dispose of the private bundle and its credentials
when evidence collection is complete. The observer never SSHes into a host,
stops remote processes, or changes a remote firewall.

## Validation boundary

The generated configurations have passed the pinned server's config parser.
The automated preflight test uses three actual routed private network
namespaces and checks distinct authenticated server IDs, rejection of a
wrong cluster identity, and refusal of a nonempty account. The existing
hosted routed TLS Rust integration (PR #366) passed. This new external
stop/restart orchestration has not yet been exercised on separate machines;
the current runner has no independent external test hosts. This increment
does not qualify real multi-host operation, network fault recovery across
physical failure domains, production throughput, upstream losslessness,
or durable strategy execution effects.

## Certificate preflight (#470)

The launcher additionally validates the generated broker certificate against
its bundle CA, both TLS server/client purposes, exact single IP SAN and
matching private key using OpenSSL 3.x before invoking NATS. Qualification
files are bounded to 64 KiB, owner-controlled, regular and singly linked;
private files refuse group/other permissions. Leaf opens do not follow
symlinks or block on FIFOs. Duplicate JSON fields are refused. The observer
loads its CA through the same bounded private-file reader.

The certificate checks use a private temporary snapshot including the key;
set TMPDIR to an approved private encrypted or memory-backed filesystem.
Keep the original bundle and all ancestors immutable until the broker
opens its files. These checks do not independently authenticate the bundle
CA or replace authenticated distribution and host attestation. The existing
synthetic unit suite exercises generated PKI, wrong node identity, mismatched
keys and unsafe inputs; no physical multi-host qualification is asserted.

## Local broker lock lifecycle (#512)

The launcher accepts only a regular singly linked caller-owned mode-0600
`node.lock`, refuses symlinks, special files and lock contention, and checks
the named inode before starting the broker. Keep the lock file and its
parent directory intact. The foreground Python launcher now retains its
lock descriptor while waiting for NATS, independently of whether NATS
keeps the inherited descriptor. SIGINT, SIGTERM and SIGHUP sent to the
launcher are forwarded to the dedicated child; the launcher reports the
child exit status and releases the lock on exit. Use the foreground terminal
or signal the exact verified launcher, not a process selected by name.

This is a cooperating local-process lock, not crash-proof ownership. If the
launcher is forcibly killed, a surviving broker that closed its inherited
lock descriptor may no longer be protected. Verify that the old broker
has exited before any restart after ambiguous interruption; never remove
or replace the lock inode to bypass contention. Protect the bundle and
all ancestors from untrusted writers. Synthetic tests exercise unsafe
lock identities, contention and a child that closes its inherited lock.
Actual physical-host qualification remains outstanding.

## Hosted namespace healing diagnostics (#558)

The separate local routed TLS partition drill now gives the healed stream
and runtime consumer one shared 60-second monotonic observation budget,
with a maximum five seconds per read and a 210-second overall drill deadline.
Previously each convergence wait used the generic 25-second poll budget.
The hosted #556 failure showed a new stream leader near the old deadline;
the precise cause of delayed convergence is unconfirmed. No publish, ACK,
replay or membership predicate has been relaxed, and no failed drill is
silently retried. A timeout emits sanitized last-observed replica membership,
current/offline flags and poll/error counts. Success records the initial
healing convergence duration and budget in milliseconds, before independent
replay and final checks. The physical multi-host observer is unchanged.
These are synthetic test deadlines, not production recovery targets or a
claim that failover is faster. The namespace holders still expire at 240s.

## Version 2 selected external failover evidence

The operator-driven observer now retains a separate
`qualification-preflight.json` on admitted failover runs, after the
single-use `qualification-started` marker and before provisioning. It records
six authenticated account observations (both accounts on each of the three
named brokers), including exact zero stream, consumer, storage and memory
counters. `--preflight` remains read-only and prints the versioned preflight
record without writing a qualification file or consuming the run.

The success-only `qualification-evidence.json` is now schema version 2.
The observer checks the identity of administrative connections against the
preflight and rejects a restarted server ID matching **any** original ID.
After healing it reconnects independently to all three addresses under both
accounts and requires the expected IDs: exactly the selected broker changes.
It records the observed stream and consumer leaders, first/last sequence,
message count, ACK floor and pending/unconsumed counts before interruption,
under the surviving majority and after restart. Before and after the outage,
all three stream and runtime-consumer replicas must be current. The initial
leader must still be the selected stop target when the pre-outage cursors are
observed. The observer refuses to write success unless the complete receipt
passes the same structural checks as the offline verifier.

For an offline review, copy **only** these three internal records to a private
review directory; do not export bundle credentials, certificates, keys, raw
worker logs or configuration files. Choose the SHA-256 digests from a trusted
operator inventory retained at acquisition time, not from an untrusted
receipt's self-reported values:

```sh
python3 -B scripts/review_jetstream_external.py \
  --root /absolute/private/review \
  --manifest-sha256 "$SELECTED_MANIFEST_SHA256" \
  --preflight-sha256 "$SELECTED_PREFLIGHT_SHA256" \
  --evidence-sha256 "$SELECTED_EVIDENCE_SHA256"
```

The reviewer is stdlib-only and performs no connections, subprocess launches,
remote actions or directory enumeration. All three fixed files are bounded to
16 KiB, pinned by descriptors and rehashed before successful return; duplicate
fields, noninteger numbers, unexpected fields, symlinks, hardlinks and special
files are refused. It checks exact manifest/run binding, six empty account
observations, server identity continuity, elected leader and cursor boundaries,
ordered replay 1–3, and recorded foreign-scope assertions. Its summary omits
private addresses and server IDs. Historical unversioned receipts are not
silently upgraded; a new separately authorized run is needed for v2 review.

These are sequential observations, not an atomic distributed snapshot; the
reviewer checks recorded contracts, not authenticity or independent execution.
The receipt does not prove that two failed socket observations cover every
instant of the outage or that three private addresses correspond to distinct
physical hosts. Physical-host inventory, operator stop/restart records and
independent execution attestation remain necessary. No production, power-loss,
throughput or durability SLA qualification is inferred. The existing routed
namespace preflight and new deterministic observer/reviewer tests do not
substitute for a physical multi-host failover run.
