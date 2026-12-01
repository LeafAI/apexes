# Scoped JetStream accounts and runtime authorization

Feature 8.3, issue #240. The shared connection policy accepts either the
existing token or a complete username/password pair. Configure exactly one
mode; the presence of an empty, partial, mixed or malformed credential is an
error, not a reason to fall back to another mode. Remote TLS requirements,
explicit broker pools, optional CA roots and bounded connection attempts
remain unchanged. The token mode is preserved for existing isolated
deployments, but a server-wide token is not a least-privilege role boundary.

For scoped operation, set the capture environment to:

    APEXES_CAPTURE_NATS_URL=tls://broker.example:4222
    APEXES_CAPTURE_NATS_USER=testnet_capture

Inject APEXES_CAPTURE_NATS_PASSWORD using the secret mechanism and unset
APEXES_CAPTURE_NATS_TOKEN. The inbox process instead uses
APEXES_INBOX_NATS_URL, APEXES_INBOX_NATS_USER=testnet_inbox and
APEXES_INBOX_NATS_PASSWORD; unset its token. Optional CA variables retain
the same meaning. Use mainnet_capture and mainnet_inbox only with the
corresponding mainnet configuration and distinct credentials.

Usernames must be 1–64 ASCII alphanumeric, underscore or hyphen. Each user
has a separate request/reply prefix, `_INBOX.apexes.<user>`. Credentials
and certificate trust must match on every endpoint in a pool. The
application does not provision broker users or verify cluster/account
identity independently; operators must configure only trusted endpoints.

## Broker provisioning

The checked-in `deploy/jetstream/accounts.conf` is an include fragment for
NATS 2.15.3, not a standalone broker configuration. Provision TLS, persistent
storage, server-level resource limits and independent operational credentials
separately. Supply the six named server password variables using the broker
secret environment; do not commit actual passwords or use example names as
passwords. Prefer hashed server-side passwords where supported; the clients
receive the corresponding original secrets. Keep admin credentials out of
runtime environments.

The example establishes TESTNET and MAINNET accounts with JetStream enabled,
no imports/exports, and three distinct identities each. Provision the
matching checked-in stream/consumer JSON as the account's admin. Stream
names, producers, symbols and durable identities must match the selected
scope. Do not apply destructive changes to preexisting streams.

- Capture: publish only its exact market subject and request its stream
  information; subscribe only to its own reply prefix.
- Inbox: request only its stream and durable metadata, next pull and
  acknowledgments for that durable; subscribe only to its own reply prefix.
- Admin: provision and inspect resources only in its own account.

No wildcard market publication, cross-role reply subscription, generic
JetStream management rights or cross-account access is granted to runtime
users. The ACK wildcard is scoped to the specific stream and consumer in
the ordinary non-domain JetStream acknowledgment subject format. The
example is not a generic ACL for every NATS topology: domain-qualified
acknowledgments, account exports/imports, and a differently named scope
require explicit review and qualification. One trusted owner of each
producer and durable remains required; these ACLs are not a distributed lock.

## Reproducible verification

`scripts/qualify_jetstream_acl.py` starts a fresh token-free, authenticated
loopback broker using the exact account include and synthetic random
passwords. It provisions both existing deployment scopes using their
respective admins and confirms exact publication, pull and confirmed ack
with the restricted users. It checks 22 server-reported permission denials
(including foreign scope, destructive management, wrong role and foreign
reply subscriptions), unchanged retained message counts and lack of
cross-account stream visibility even for the account admins. It passed on
the local runner with pinned NATS 2.15.3 and nats-py 2.17.0.

The ignored Rust integration test uses the same include and a separate
isolated broker to exercise the actual shared credential policy,
JetStreamPublisher and JetStreamConsumer for both scopes. Both experiments
are required by the existing CI qualification entrypoint
`bash scripts/check_jetstream.sh --rust`. Local Rust compilation is blocked
by the missing cc linker; hosted CI must validate actual adapter behavior.
No production account, remote broker or exchange is contacted. Physical
multi-host deployment, live partition reconnect and remote ACL operation
remain unqualified; keep feature 8.3 In progress.

For the combined routed TLS/account/partition experiment and bounded
client reconnect policy, see [remote qualification](2026-12-01-apexes-jetstream-remote-design.md).
