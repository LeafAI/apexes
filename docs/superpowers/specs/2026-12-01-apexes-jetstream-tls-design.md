# Explicit TLS broker pools for finite JetStream companions

Feature 8.3, issue #240. The capture companion and the engine inbox
(including paper tail) now share one validated connection policy.
An operator can use the existing URL environment variable to specify one
to three explicitly trusted TLS endpoints of the **same** cluster and
authorization scope, in preferred order. The token applies to the whole
pool. For least-privilege username/password mode, see
[scoped accounts and runtime roles](2026-12-01-apexes-jetstream-acl-design.md). Never mix independent clusters or mainnet and testnet in one pool.

For example, set the following in the capture process environment:

    APEXES_CAPTURE_NATS_URL=tls://broker-a.example:4222,tls://broker-b.example:4222,tls://broker-c.example:4222
    APEXES_CAPTURE_NATS_CA=/etc/apexes/broker-ca.pem

Set APEXES_CAPTURE_NATS_TOKEN through the existing secret mechanism.
Use APEXES_INBOX_NATS_URL, APEXES_INBOX_NATS_CA and
APEXES_INBOX_NATS_TOKEN independently for the engine. The URLs above
are examples, not running endpoints. The CA file is optional for TLS;
when provided it is an absolute, nonempty, regular, single-link file
without a symlink alias containing the PEM trust roots for this pool. In the
pinned async-nats client, configured roots
replace the default native roots; certificate hostname/IP verification
remains enabled. Mount the file read-only and protect it against
modification. Never distribute a CA private key to a client.
Omit CA to use the default platform trust. Single IPv4 loopback plaintext
connections remain supported for local testing, but cannot be combined
with TLS or other plaintext endpoints.

For brokers that require mutual TLS, optionally set both
`APEXES_CAPTURE_NATS_CLIENT_CERT` and `APEXES_CAPTURE_NATS_CLIENT_KEY`
(or the corresponding `APEXES_INBOX_NATS_...` variables). The certificate
must be direct-issued by the broker's dedicated client CA and include
`clientAuth`; it does not replace the token or scoped username/password.
The client certificate and key paths must be absolute, regular, single-link
files without symlink aliases. On Unix, the key must belong to the process
UID and have exactly mode 0400 or 0600. Keep the key on a private read-only
mount and protect parent directories against replacement. The NATS client
loads the files during TLS setup; path validation is not a defense against
concurrent privileged filesystem replacement.
On the broker, enable client verification with its dedicated issuing CA
(e.g. `tls { ca_file: "/etc/nats/client-ca.pem"; verify: true }` alongside
the broker certificate and key). This server-side setting is required for
mTLS to be mandatory; a client certificate alone cannot force the server to
request or verify one.

The policy refuses credentials in URL authorities, paths, query strings,
fragments, escaped characters, empty/duplicate entries, zero ports,
mixed schemes and more than three endpoints. No broker-advertised
redirects are accepted. Initial connection has a ten-second overall
deadline, with three-second connection timeout per resolved address;
the pinned client limits reconnect attempts to the pool size. DNS and
handshake delays may consume the initial deadline before every endpoint
has been tried. Authorization failures are not a reason to continue
trying other endpoints. The library can reconnect only to the supplied
pool. It cannot establish that independently configured endpoints
actually share one JetStream cluster: that is an operator prerequisite.

This change does not add implicit retries of publication, journal
rollbacks, or retries of a lost acknowledgment. Existing application
deadlines, exact-byte pending outbox state and inbox commit-before-ack
policy still apply. An ambiguous publication must still be reconciled.

## Verification

Unit cases cover explicit pool bounds, insecure or mixed schemes, URL
credentials and ambiguous inputs, duplicate entries, token and CA path
validation. The ignored real-server Rust test generates temporary
private CA and leaf certificates using openssl, runs only an isolated
loopback pinned NATS process, and checks that a stalled preferred
endpoint falls back to a verified TLS broker, that JetStream account
lookup succeeds, and that absent CA, hostname mismatch and incorrect
credentials are rejected. It is required by
`bash scripts/check_jetstream.sh --rust`. No external service or
persistent broker state is used.

The certificate/broker fixture was independently checked on the runner
with the pinned NATS 2.15.3 and nats-py 2.17.0: private CA acceptance,
default trust refusal, hostname mismatch refusal and wrong token refusal.
Local Rust compilation could not proceed because the runner has no cc
linker; the actual shared-policy Rust test and hosted workspace checks
must pass before merge. This fixture evidence is not a claim that the
Rust test has already passed. Physical multi-host quorum deployment,
remote access controls, client reconnect under a running partition,
production throughput and execution-state recovery remain open.

For the combined routed TLS/account/partition experiment and bounded
client reconnect policy, see [remote qualification](2026-12-01-apexes-jetstream-remote-design.md).
