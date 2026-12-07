# Independently retained inbox prefix checkpoint (#240)

A durable consumer policy pin binds the broker identity and the local
journal selection, but cannot by itself detect restoration of an older
otherwise valid journal. An independently retained exact committed prefix
checkpoint provides a separate lower-bound selection.

## Local-only observation

With the existing inbox owner stopped, inspect a committed prefix:

    apexes-jetstream-inbox --config inbox.json --inspect-prefix --checkpoint-count 64

The count must be between 1 and 1024 and already committed. This command
does not connect to NATS, open a new journal, remove staging, pull or ACK.
It acquires the existing cooperating journal lock, validates the selected
scope/durable/version/policy and complete committed snapshot, and verifies
any previously selected checkpoint. The receipt contains the selected
checkpoint, observed committed high-water and whether a staging entry was
present. A present stage is not interpreted or declared safe to remove.
No broker timeout, creation or capture flags are accepted for this action.

Independently retain the checkpoint object and use it in the existing
inbox selection JSON:

    "prefix_checkpoint": {"count": 64, "sha256": "<selected lowercase digest>"}

The checkpoint is independent of the journal directory and not silently
refreshed. The explicit count is the selected prefix, not the target
capture count or current high-water. Explicit null, unknown fields,
malformed digest or invalid count refuses. Omission retains the legacy
behavior without independent rollback protection.

The normal CLI capture, engine inbox tail and local committed prefix
readers validate the entire committed journal and this selected prefix
before any staging cleanup. An independently selected checkpoint forbids
creation of a replacement journal. A longer journal is accepted only
when its exact selected prefix still matches. A shorter journal or
conflicting valid replacement refuses without staging cleanup.

## Fingerprint contract

SHA-256 covers the following byte sequence:

- A length-framed ASCII domain string apexes-inbox-prefix-checkpoint-v1.
- One byte for the journal format version.
- Length-framed exact scope and durable UTF-8 bytes.
- A one-byte policy presence tag (0 absent, 1 present), followed when
  present by the length-framed exact lowercase policy digest.
- The selected count as an unsigned big-endian 16-bit integer.
- Exactly the first count retained payload strings as length-framed
  UTF-8 bytes, in producer order.

Every length frame starts with an unsigned big-endian 64-bit byte length.
The digest intentionally excludes the unselected suffix and filesystem
metadata. It does not change when a valid suffix is appended. No payload
normalization or decimal conversion is performed when hashing.

The existing local byte continuity and lock checks surround observation.
An observed continuity failure latches the opened checkpoint handle,
requiring explicit reopen even if the bytes were restored. A bad count
does not imply a filesystem failure. Independent checkpoint verification
does not make the directory tamper-proof, authenticate broker history,
prove broker ACK state, or detect restoration that retains the entire
selected prefix but loses later unselected events. The selected digest
must be retained and trusted independently; a caller that replaces it
can defeat the selection. No automatic checkpoint advance or migration
is included.

## Qualification

Unit tests exercise append-stable checkpoints for both formats, exact
scope/version/policy/payload binding, rollback and conflict refusal with
staging preservation, malformed and incomplete selection, exclusive lock
refusal, and latched continuity failure. Existing isolated real-broker
policy tests continue to cover pinned journal recovery and extension.
CLI parser tests separate local observation from broker-facing operations.
Physical multi-machine and actual deployment qualification remain open.
