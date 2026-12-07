# Independently pinned JetStream consumer rebind (#240)

An admitted guarded pull consumer checks its stream and consumer identity
and policy before/after pull and before ACK. A process restart previously
lost that in-memory identity; rebinding by name alone could admit a
replacement durable. This increment permits an independently retained
policy pin to be required on every new guarded handle.

## Read-only observation and explicit selection

With an explicitly selected existing broker, stream, producer scope,
symbol and durable, the finite inbox operator supports:

    apexes-jetstream-inbox --config inbox.json --timeout-seconds 3 --inspect-policy

This action performs the same guarded stream and consumer INFO admission
checks as a guarded bind. It does not open or create the local journal,
pull a message, acknowledge, or reconfigure a broker resource. It
cannot be combined with --create or --max-deliveries. It emits only the
scoped identity, policy SHA-256 and explicit non-authority flags, not the
raw broker configuration or credential. The connection remains subject
to the existing explicit endpoint/authentication/TLS configuration.

Review and independently retain the observed policy SHA-256 for the
intended original durable. Include the lowercase 64-character digest
in the existing inbox selection JSON as "policy_sha256". The finite
capture and engine's direct InboxTail both use that selected digest.
An invalid or explicitly null value refuses; omission retains the
legacy handle-only guard for backwards compatibility. Existing local
prefix-only readers do not contact a broker and cannot verify its pin.

Pinned bind validates the selected original stream/consumer incarnation
and supported policy before exposing the handle. It never falls back to
an unpinned bind or silently updates the selection. A mismatched pin
refuses before pull or ACK. For a new capture the local journal is not
created before admission; existing capture locks and checks the selected
local journal first. A policy observer supplied with an existing pin
also refuses a mismatch. After bind, the existing point-in-time guard
continues checking the exact admitted configuration and latching on
refusal.

## Fingerprint contract

The versioned digest covers the canonical application scope (including
venue and symbol), durable name, broker-reported stream and consumer
creation timestamps in nanoseconds, and the complete supported
async-nats stream and consumer config projections. It recursively sorts
JSON object keys, preserves array order, and bounds the encoded identity
to 256 KiB. Creation timestamps are strings to avoid JSON numeric
truncation. Delivery/ACK progress counters are intentionally not included
because they change normally.

The pin is independent of local journal data. Preserve the original
selection across restarts, and do not replace it merely because a new
observation produces a different hash. A deliberate policy migration
or new broker identity requires separate qualification and independent
operator selection. A restored configuration with the original creation
identity may match again; a pin cannot attest uninterrupted policy
history. A replacement created with the same names and policy is
rejected when creation identity changes. The observed supported config
schema may change with a future pinned client upgrade, so a changed
digest must be investigated rather than automatically migrated.

Neither the pin nor a successful INFO check establishes physical
broker provenance, a distributed exclusive consumer lock, atomic
broker fencing, durable ACK survival, message completeness, or
idempotent external trading effects. A copied or impersonated broker
can return matching metadata, and transient changes between INFO
requests cannot be ruled out. Preserve the existing explicit recovery
and local journal controls.

## Qualification

The real isolated NATS test suite covers normal ACK progress across
handles, persistent broker process restart, compatible stream/consumer
configuration changes, same-name consumer and stream recreation, and
scope or digest mismatch before any pull. Unit tests cover canonical
hashing, malformed digest refusal, optional configuration admission and
separation of policy observation from capture flags. The existing CI
JetStream gate executes the broker suite with a pinned server binary.
Physical multi-machine deployment qualification remains outstanding.
