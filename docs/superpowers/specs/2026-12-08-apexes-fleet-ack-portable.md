# Portable selected fleet incident acknowledgement review (#265)

The shared acknowledgement journal serializes cooperating writers on one
trusted host. It is not a distributed SQLite deployment. A second host
can now independently verify a selected snapshot of that journal and its
complete incident history, without DB access, HTTP credentials, private
operator keys, or a connection to the collector.

## Independent selections

Retain the original fleet config digest, operator registry digest,
incident-history head and acknowledgement-journal head through a trusted
independent channel. The recipient must have the exact original config
and registry files, but should not receive the source database files or
private signing keys. The selected config contains sensitive operational
metadata even though it does not contain bearer token values; transfer
it only to authorized recipients. Do not trust hashes supplied only
inside the transfer.

The sender uses the private local history and acknowledgement databases
with the existing read-only transactions and lock ordering. Both full
journals are replayed and independently pinned heads must match:

    python3 scripts/fleet_ack_portable.py \
      --config fleet.json --config-sha256 "$CONFIG_PIN" \
      --registry operators.json --registry-sha256 "$REGISTRY_PIN" \
      --head-sha256 "$HISTORY_HEAD" --ack-head-sha256 "$ACK_HEAD" \
      export --history incidents.sqlite --ack-db ack.sqlite \
      --output selected-fleet-ack.json

The export produces an exclusive, private, synced canonical JSON file
and reports its exact SHA-256. Preserve that digest independently before
transferring the file. The transfer contains only the selected state
sweeps, signed acknowledgement statements, acceptance metadata and
chain hashes. It never copies SQLite sidecars, tokens, raw service
responses, operator private keys or public-key registry contents.

## Independent recipient

On the receiving host, with the same independently retained selections
and separately trusted original config and registry, run the preceding
common arguments with:

    verify --bundle selected-fleet-ack.json \
      --bundle-sha256 "$BUNDLE_PIN" --output verified-status.json

The reviewer replays every selected history row using the same
transition, sequence, clock, scope and hash checks as the database
reader. It reconstructs occurrence identities from the historical
states, then verifies all acknowledgement rows, the causal signed
selection, registered Ed25519 keys, expiry at acceptance and exact
acknowledgement chain. Both selected heads must match. A changed,
truncated, duplicated or reordered journal cannot yield a successful
report. Recomputing hashes does not bypass signature verification.

The resulting report identifies the selected observation completion time,
current-at-that-observation incident occurrences and their first
acknowledging operators. A later state change or observation gap ends
an occurrence; an old acknowledgement never attaches to a recurrence.
The receiver does not need, create or modify a SQLite journal.

## Limits and authority

The entire canonical portable file is bounded to 16 MiB, and all original
row and journal count limits apply. Oversized transfers refuse rather
than returning a partial history. There is no implicit range, pagination,
automatic retention rotation or automatic adoption of a new selected
head. Existing output files are not replaced. The selection and export
must be repeated explicitly for a newer observed head.

This proves neither that the selected head is latest nor that upstream
observations were complete or true. Acceptance timestamps are recorded
journal metadata, not a trusted remote timestamp service. The source
host still controls its local journal. No external custody, continuous
availability, recovery, execution, acknowledgement authority or alert
suppression is asserted. The bundle cannot be imported as an active
journal or used to issue a new acknowledgement. Actual multi-host
incident response and key custody remain operational qualification tasks.

Tests exercise an independent no-database recipient, real disposable
Ed25519 signatures, exact heads, recurrence, tampering and rehashing,
truncation/reordering, bounds, noncanonical JSON, symlink refusal,
unchanged source files and exclusive CLI output.
