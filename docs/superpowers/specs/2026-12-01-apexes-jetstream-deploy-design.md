# Opt-in JetStream deployment examples and scope isolation

Feature 8.3 / issue #240. The existing WebSocket gateway and engine image
entrypoints remain unchanged. The gateway image additionally includes
`apexes-jetstream-capture`; the engine image additionally includes
`apexes-jetstream-inbox`. Both runtime image builds execute the companion's
`--help` as the non-root runtime user to catch absent binaries or libraries.

## Bounded topology

The examples in `deploy/jetstream/` are explicit, independent Binance Spot
BTCUSDT testnet and mainnet producer scopes. Each has exactly one subject,
one file-backed limits-retention stream, and an explicitly named pull durable.
Do not use the same producer identity in different stores or across networks.
Each example is single replica, with at most 1024 broker messages, 32 MiB
stream bytes, 256 KiB/message, 24-hour retention, and 120-second duplicate
window. Discard-new refuses excess messages rather than evicting them to make
room. Time-based expiry still applies; retention is not an archival guarantee.
Local inboxes also have an independent 8 MiB snapshot bound.

These JSON files contain no credentials. Stream and consumer files use NATS
JetStream API JSON (durations in nanoseconds); the capture and inbox files use
the Apexes CLI schemas (timeouts in seconds). Use a broker administrator to
create new streams and consumers from the corresponding JSON; verify the
effective settings before handing the scope to a runtime operator. Do not
replace, purge, reset or modify an active stream or durable to match a sample.
For a previously used namespace, reconcile existing state instead.

## Operator procedure

1. Choose the testnet example first; explicitly review all network, stream,
   producer, subject, symbol and durable fields. Use independent credentials
   and broker access controls for different networks. Namespace separation
   alone is not an authorization boundary.
2. Provision the broker with TLS and verified certificates on remote hosts.
   Set the capture process's `APEXES_CAPTURE_NATS_URL` and
   `APEXES_CAPTURE_NATS_TOKEN`, and the inbox process's
   `APEXES_INBOX_NATS_URL` and `APEXES_INBOX_NATS_TOKEN` in their respective
   secret environments. Use no embedded credentials in URLs. Plain NATS
   is allowed only on IPv4 loopback. For a trusted same-cluster TLS pool or
   a private CA, see [explicit TLS broker pools](2026-12-01-apexes-jetstream-tls-design.md).
   Prefer [scoped user credentials and account ACLs](2026-12-01-apexes-jetstream-acl-design.md)
   over server-wide tokens for production. Do not use a broker administrator's
   credentials for runtime processes.
3. On the respective hosts create the two existing empty private directories
   named by the JSON (mode 0700, owned by the runtime user) on local persistent
   storage supporting exclusive locks, atomic rename and fsync. Bind mount
   these directories at the configured absolute paths when using containers.
   Mount only the appropriate JSON read-only at /etc/apexes/selection.json.
4. Override the image entrypoint explicitly. For the first invocation in a
   newly provisioned scope, use the following arguments (never repeat
   `--create` on existing state).

   Gateway image: `/usr/local/bin/apexes-jetstream-capture --config /etc/apexes/selection.json --create`

   Engine image: `/usr/local/bin/apexes-jetstream-inbox --config /etc/apexes/selection.json --create --max-deliveries 16 --timeout-seconds 10`

   These are finite jobs, not replacements for the long-running image
   services. Override/disable the default image HTTP healthcheck for these
   jobs. An empty pull is not proof of completeness; check the durable prefix
   before running a selected simulation. Never run a second consumer of the
   same durable concurrently with the tail or capture job.
5. For recovery, open existing state without `--create`. After an ambiguous
   publish, reconcile the broker's exact sequence/bytes and duplicate window
   before authorizing `--retry-pending`. Do not blindly retry or roll back
   either journal. Lost state requires a new producer namespace and explicit
   reconciliation; gaps, capacity refusal, expiry and failed acknowledgment
   stop the relevant finite process. A fresh simulated Paper run can replay
   the chosen prefix; it cannot resume already-executed strategy effects.

## Reproducible evidence

Run `bash scripts/check_jetstream.sh --rust` (CI pins and verifies NATS server
2.15.3 and nats-py 2.17.0). The added qualification reads the checked-in broker
and application examples, creates two independent streams and the same
durable name in each on an isolated authenticated loopback broker, publishes
synthetic versioned market envelopes, and checks:

- cross-stream expected-stream rejection and exact duplicate receipts;
- one pending acknowledgment prevents the next testnet delivery;
- testnet reaches its configured message limit and refuses overflow while
  mainnet still publishes and acknowledges successfully;
- after restarting the isolated broker, both streams retain their own
  counts, mainnet's acknowledged messages are not redelivered, testnet's
  pending first delivery is redelivered exactly, and independent ack floors
  advance to sequence two.

Local run against the pinned versions passed all checks (two synthetic scopes,
capacity isolation, expected-stream refusal, deduplication, independent ack
floors after restart). Hosted Docker and full Rust CI are required for the
image changes. No exchange connection, real multi-host deployment, network
partition, cross-account ACL verification, production capacity sizing,
lossless source capture, or execution-state checkpoint is qualified here.

## Exact example preflight and effective configuration checks (#595)

The qualification scripts validate both checked-in scopes as one bounded
input set before provisioning the disposable broker. All eight JSON files
must match the exact documented example profile, including identity, paths,
retention, replication and duration fields; unknown fields, duplicate keys,
noninteger numbers and boolean substitutions are rejected. This is not a
validator for arbitrary operator-customized configurations. The account
include is retained as bounded original bytes for the ACL experiment;
NATS itself parses that fragment. The SHA-256 map identifies all nine
observed input files. Descriptor-relative reads reject symlinks, hardlinks,
special files and observed late identity changes. A trusted immutable
checkout and ancestors remain necessary; this is not an atomic snapshot.

The broker qualification compares every declared stream and consumer field
against the effective creation response and subsequent inspection, including
after restart and after the ACL experiment. Undeclared server defaults are
not independently qualified. The synthetic ACL matrix now verifies 100
server-confirmed denied operations across both accounts and runtime roles,
covering additional management, cross-role and wildcard subscription cases.
Only exact observed operation and subject errors count, within the
lowercase error representation exposed by pinned nats-py. The broker still
retains the expected message count and acknowledged prefix. No real brokers,
credentials, exchanges or trading services are used. The example profile
and production ACLs are unchanged. Physical multi-host qualification and
production provisioning authority remain outside this experiment.
