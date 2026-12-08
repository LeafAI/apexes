# Shared signed fleet incident acknowledgements (#265)

A dedicated, private shared acknowledgement journal lets independently
registered operators record that an exact observed fleet incident was
seen. It never resolves an incident, suppresses webhook delivery, changes
an engine, or grants order permission. All cooperating writers use the
same journal on one trusted host; do not use an unqualified shared
network filesystem.

Select the exact fleet config, nonempty incident history head and a
separate immutable registry. The registry is JSON with schema_version 1,
namespace, fleet_config_sha256, and operators: each operator has identity,
key_sha256 (SHA-256 of its DER Ed25519 public key), public_key_pem (PEM
text). Independently retain the registry file hash. Keep private signing
keys off the collector host. Distinct identities must have distinct keys.
A registry change requires a new separately selected acknowledgement
journal; this version does not implement key rotation or revocation.

An incident is an observed non-running health or non-fresh-priced
snapshot state, separate for each session and axis. A changed state,
including unavailable, or a recorded observation gap over 30 seconds
ends the previous occurrence. A later repeated condition starts a new
occurrence, and cannot inherit the previous acknowledgement. Unknown,
unavailable and unpriced are not recovery. This is not evidence of
continuous state between sweeps.

To discover IDs without creating an acknowledgement database, run the
list subcommand with the common independent selections. For a
new journal use a zero acknowledgement head. Prepare an exact statement
for the currently observed occurrence and named registered operator:

    python3 scripts/fleet_incident_ack.py --config fleet.json \
      --config-sha256 "$FLEET_PIN" --history incidents.sqlite \
      --head-sha256 "$HISTORY_HEAD" --registry operators.json \
      --registry-sha256 "$REGISTRY_PIN" prepare --actor alice \
      --occurrence-id "$OCCURRENCE_ID" > statement.json

The statement is the canonical JSON output. Sign the exact domain
prefix and statement bytes on the separately controlled signing host:

    { printf 'APEXES-FLEET-ACK-SIGNATURE-V1\n'; cat statement.json; } > message.bin
    openssl pkeyutl -sign -inkey alice-private.pem -rawin \
      -in message.bin -out signature.bin

Submit with the same independent selections, acknowledge --ack-db
/private/ack/ack.sqlite --ack-head-sha256 "$ACK_HEAD" --statement
statement.json --signature signature.bin. A bounded lifetime (default
120 seconds, at most 300 seconds) and causal observation time apply.
The selected history head must still match and the occurrence remain
active. An unrelated history advance requires a fresh statement.
Successful first acknowledgement returns a new acknowledgement head;
retain it independently. An already-acknowledged occurrence preserves
the first operator and existing head. A stale writer cannot silently
overwrite or append to an unexpected journal.

The status subcommand accepts the same common selections plus --ack-db
and --ack-head-sha256. It replays the complete bounded history and
acknowledgement chain, verifies every stored signature and selected
occurrence against the signed historical observation, and projects only
currently observed occurrences. The journal has a 256-entry bound; rotate
by explicitly selecting a new registry/journal after retaining the old
head. There is no automatic pruning, mutation of incident history,
network listener, external custody guarantee or recovery authorization.

Tests exercise real disposable OpenSSL Ed25519 signatures, SQLite
persistence, two independent operators, duplicate acknowledgement,
independent axes, changed-state and gap recurrence, stale selection,
expired or wrong signatures, and rehashed tampering.
