# Independent offline inbox audit review (#240)

The finite inbox operator produces separate read-only local-prefix,
ACK-floor and retained-prefix observations. A reviewer must not assume
that matching counts or recorded success flags establish the original
checkpoint or that the observed ACK floor identifies a producer index.

## Explicit evidence selection

Stop the cooperating inbox owner and use the originally independently
retained policy and checkpoint. Preserve the exact committed version-2
consumer.json snapshot in a separate evidence directory, and independently
retain its SHA-256. Preserve exact stdout and exit status from each
read-only observation. The local observation must already be bound to
the selected prior checkpoint, with its explicit count. Both broker
observations must use the same independent policy and checkpoint.

The review requires four independently selected exact file digests and
three recorded successful exit statuses. Example invocation:

    python3 -B scripts/review_jetstream_inbox_audit.py \
      --snapshot evidence/consumer.json SNAPSHOT_SHA256 \
      --local evidence/local.json LOCAL_SHA256 --local-exit 0 \
      --ack evidence/ack.json ACK_SHA256 --ack-exit 0 \
      --retained evidence/retained.json RETAINED_SHA256 --retained-exit 0 \
      --network testnet --symbol BTCUSDT \
      --stream binance-testnet-market --producer binance-testnet-feed \
      --durable worker --policy-sha256 ORIGINAL_POLICY_SHA256 \
      --checkpoint-count 3 --checkpoint-sha256 ORIGINAL_PREFIX_SHA256

Replace the illustrative selections with original independently retained
values. Do not use a newly observed digest as a substitute for the
original independent selection. Evidence files may contain market
payloads; store and transfer them privately. Do not point the reviewer
at the live journal directory. It does not acquire the runtime owner
lock or contact the broker.

## Validation

The bounded file reader retains regular single-link descriptors and
directory identities, verifies selected byte hashes, and rechecks every
descriptor and path before returning. Duplicate file identities,
duplicate JSON keys, invalid numeric representations, nonzero/boolean
statuses, unexpected fields, noncompact receipts, and scope drift
refuse. The reviewer independently recomputes the version-2 checkpoint
from exact snapshot payload strings using the documented length-framed
SHA-256 contract. It checks contiguous producer sequence, supported
market-event tags and envelope scope, not full Rust market-event
semantic validation. It verifies all recorded selected payload digests
and the ACK-floor payload digest against exact local bytes.

Each retained row must have its expected producer index and a strictly
increasing stream sequence. A nonzero ACK floor inside the independently
selected prefix must map to the same producer sequence in both
receipts. A floor beyond that selection must not be mapped to a selected
row. A zero floor has no payload or inferred acknowledgment. The
recorded consumer progress, selected scope, count, checkpoint, local
high-water and staging presence must agree across the applicable
observations. Any disagreement refuses; do not combine observations
from changing broker states into a success report. A matching recorded
progress observation does not prove that separate commands observed
one atomic snapshot.

The report includes only scope, selected hashes, recorded counters and
payload hashes; it never emits raw market payloads, credentials or
local filenames. It explicitly denies independent process status,
broker provenance, atomicity, full stream/ACK history, durable ACK
survival, distributed ownership, physical multi-host qualification,
cleanup, resume and deployment authority. The review cannot prove that
the operator really ran, that the selected evidence was honestly
retained, or that the broker history remained unchanged.

The existing JetStream gate runs the Python unit tests and the actual
Rust operator process tests. The positive restricted-principal process
fixture now passes exact stdout and snapshot bytes to this independent
reviewer and verifies the resulting non-authoritative report.
