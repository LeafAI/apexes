# Reconciliation-only finite capture companion (#240)

The producer outbox already supports verifying exact attempted bytes at a
selected retained JetStream stream sequence. The finite Spot capture
companion exposes that action without opening a Binance subscription or
re-entering the capture loop.

## Explicit selection

Use the original capture configuration and independently verified broker
account, stream and original outbox directory. Select the original
pending producer sequence from local incident evidence and the broker
stream sequence from independent broker evidence. Do not substitute the
producer sequence, last message, consumer cursor, or message ID for the
broker sequence just because they appear similar.

Run only the dedicated reconciliation action, for example:

    cargo run --locked -p apexes-market-data-gateway \
      --bin apexes-jetstream-capture -- \
      --config /path/to/original-capture.json \
      --reconcile-retained BROKER_STREAM_SEQUENCE \
      --confirm-producer-sequence ORIGINAL_PRODUCER_SEQUENCE

Both sequence arguments are positive integers and required together.
They conflict with creation and explicit retry. Configuration and the
original journal are validated before any broker connection. A missing,
locked, mismatched, unattempted or already cleared journal refuses;
there is no fresh producer initialization. The original committed
snapshot remains under its exclusive local lock throughout the action.

The connection uses the existing explicit APEXES_CAPTURE_NATS settings
and the original capture stream admission policy. Only the configured
broker is consulted. The underlying retained reconciliation API also
checks the durable stream policy and exact selected raw broker
sequence, subject, singleton headers and immutable pending bytes. The
operator needs permission to inspect the stream and retrieve the
selected retained message. The action neither provisions nor scans the
stream and needs no Binance credentials or market observation.

## Result

The versioned JSON result records the independently selected
coordinates, distinct retained observation evidence (when available)
and whether local cleanup was confirmed. It does not include the raw
event or credentials. There are no publish acknowledgements or
captured-event counts in this result.

* Exit 0, retained_cleanup_confirmed: exact selected retained bytes were
  observed and local cleanup was confirmed. The original high-water
  mark is preserved.
* Exit 1, unverified: the selected retained message could not be
  verified; no cleanup was attempted. Configuration, connection or
  stream-admission errors also stop with a nonzero exit, possibly before
  a reconciliation receipt exists.
* Exit 2, refused: the underlying outbox refused the reconciliation
  admission; no retained observation is claimed. CLI argument errors
  can also return 2 without a receipt.
* Exit 3, cleanup_uncertain: the retained observation is available,
  but durable local cleanup was not confirmed. Reopen the original
  journal before any further decision.

No positive receipt is an authorization to restart or retry. Absence
does not prove that the original attempt was rejected. Cleanup is a
local journal mutation, not a broker mutation. The command always
exits after its reconciliation attempt, including on success. Capture
requires another independently selected invocation, with no implicit
retry or continuation.

Retained equality is a point-in-time observation, not evidence of
historical uniqueness, original publication attribution, future
retention, consumption or external application effects. Multiple
entries can coexist, and other consumers or publishers can change the
stream concurrently. Do not reset the producer namespace or infer
production durability.

## Qualification

The normal capture binary tests qualify strict paired argument
admission and result semantics. The integration tests launch the actual
binary in a stripped environment. Local negative fixtures require no
broker, verify refusal before connection, lock exclusion and preservation
of attempted bytes. The pinned isolated NATS fixture loses an actual
publication receipt, waits beyond deduplication, refuses incorrect and
missing retained selections, reconciles the original exact message,
checks unchanged broker counts and reopens the same journal with a
monotonic next producer sequence. The fixture does not connect to a
live exchange or external broker.

The existing scripts/check_jetstream.sh --rust qualification now runs
the ignored real-broker capture fixture. Physical multi-host,
power-loss, production queue bounds and engine integration remain
outside this qualification.
