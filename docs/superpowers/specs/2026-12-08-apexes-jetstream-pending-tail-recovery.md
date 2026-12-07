# Committed pending-tail recovery qualification (#240)

This fixture addresses a committed but unacknowledged final delivery
across a controlled restart of a single isolated file-backed broker.
It deliberately separates read-only evidence gathering from the
privileged synthetic replay operation.

## Offline comparison contract

Retain the original policy and checkpoint and separately select the
manifest hashes of the before and after private inbox audit bundles.
The selected checkpoint must cover the entire committed snapshot.
Neither observation may contain uncertain staging.

The before bundle must record precisely one ACK-pending delivery, no
undelivered work, and a delivered stream sequence equal to the last
selected row. Its ACK floor must map to the penultimate selected
producer index and stream sequence, or be zero for a one-event prefix.
The after bundle must satisfy the existing strict quiescent contract:
the ACK floor covers all selected rows, delivered and floor counters
agree, and no pending or redelivered work remains.

The snapshot and local observation hashes and the full retained
producer-to-stream mapping must remain equal. The after consumer
delivery counter must be strictly higher than before, not merely a
higher ACK floor. The counter delta does not independently identify
individual redeliveries. Multiple additional recorded deliveries are
allowed; the comparison does not infer exactly one replay from them.

Use the independently selected values rather than deriving fresh pins
from the received bundle:

    python3 -B scripts/compare_jetstream_inbox_pending_tail.py \
      --before private/before BEFORE_MANIFEST_SHA256 \
      --after private/after AFTER_MANIFEST_SHA256 \
      --network testnet --symbol BTCUSDT \
      --stream binance-testnet-market --producer binance-testnet-feed \
      --durable worker --policy-sha256 ORIGINAL_POLICY_SHA256 \
      --checkpoint-count 3 --checkpoint-sha256 ORIGINAL_PREFIX_SHA256

Both private bundles are independently re-reviewed, with both
directories and all file identities held through the final digest
checks. Reusing a directory, changing a pinned member, or reversing
the observations refuses. No credentials, raw payloads or local
paths appear in the comparison output.

## Isolated process qualification

The existing pinned NATS gate runs the real inbox CLI using the
restricted retained-reader account. The fixture commits three events
with interleaved stream sequences 2, 4 and 6, confirms the first two
ACKs, and leaves the final event committed without ACK. It creates no
uncertain staging. The initial audit observes stream floor 4, a single
ACK pending, and all three retained messages. The broker is stopped
with SIGTERM and restarted against its original store and configuration.
Before any recovery the fixture repeats the restricted audit and checks
that the original pending-tail state and local bytes remain.

A separate privileged test operation explicitly reopens the selected
local journal using the original policy and checkpoint, binds the same
durable, and waits with a bounded deadline for redelivery. It checks
producer sequence 3, stream sequence 6, and delivery count at least two.
The real commit-and-ACK path must return AlreadyCommitted, retain high
water 3 and the same checkpoint, and confirm the ACK. An additional pull
must return no event. The snapshot bytes remain identical, with no stage.
The final independent audit verifies floor 6 and zero pending work; the
Python comparison verifies the selected before/after bundle contract.

The test is synthetic and only qualifies the observed single-broker
controlled-restart scenario. The offline comparison does not attest a
restart, actual execution, redelivery identity, causal ACK, broker
provenance, power-loss durability, distributed ownership, or physical
multi-host operation. Neither the evidence nor comparison provides
cleanup, resume, ACK, trading, or deployment authority. Do not treat a
missing stage or an equal snapshot hash as authorization to resume
production delivery.
