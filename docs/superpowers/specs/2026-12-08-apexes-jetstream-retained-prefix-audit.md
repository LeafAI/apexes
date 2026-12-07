# Independently selected retained prefix correlation (#240)

A single retained ACK-floor payload can match while an earlier selected
message has expired, been deleted, or differs from the committed local
journal. This increment provides a separate read-only observation of
every message in the independently selected committed prefix.

## Explicit action

Stop the existing cooperating inbox owner. Retain the original
policy_sha256 and prefix_checkpoint in the existing inbox selection
configuration, as described in the pinned journal and checkpoint specs.

    apexes-jetstream-inbox --config inbox.json --timeout-seconds 30 --inspect-retained-prefix

The existing committed journal is locked and verified before broker
connection. Both independent selections are mandatory. The selected
checkpoint count (1 through 1024) is the exact audit scope. The action
does not implicitly expand that scope to the local high-water or
replace the original checkpoint. No capture, creation, checkpoint
count override, other inspection, journal cleanup, or ACK is allowed.
The existing scoped TLS connection and broker INFO/message GET
permissions are required. Use an appropriate separately authorized
read-only audit principal; stream GET permission can expose other
subjects in a shared stream.

## Observation

Within the explicit bounded broker deadline, the audit observes three
matching guarded consumer INFO progress projections surrounding two
independent retained-prefix scans. Each scan starts at stream sequence
one and requests the next retained message for the exact selected
subject, incrementing the returned stream sequence with checked
arithmetic. Other subjects may interleave, so broker stream sequence
is never interpreted as the producer sequence.

Every returned message must have the selected subject, stream identity
header, one canonical message ID, and a canonical decoded event in the
selected scope. Producer sequence must equal the next contiguous
one-based local index and the raw payload must equal the exact committed
local bytes. Missing, malformed, duplicated-in-prefix, conflicting or
unavailable rows refuse, rather than skipping them. The stream identity
and supported policy match the independently selected pinned incarnation
during each scan. Both complete mappings must match, including the
exact per-row payload digest. The local committed snapshot, checkpoint
and staging presence are checked again before returning. No raw payload
or broker credential is emitted.

The receipt contains the original policy pin, selected checkpoint,
committed high-water, staging presence, consumer progress, and ordered
rows with producer sequence, stream sequence and payload SHA-256.
The observed ACK floor is mapped to a producer sequence only if the
reported nonzero stream sequence is present in those exact selected
rows; otherwise the mapping is absent. A selected retained message
is not necessarily acknowledged. The audit neither checks nor claims
the contents of the unselected suffix or the entire ACK history.
Use the separate ACK-floor audit for a specific floor beyond the
selected prefix.

## Limits

The bounded observations are not atomic, not a proof of uninterrupted
stream history, and not a distributed lock. Expired or deleted messages
may cause a correct refusal; previously removed duplicates or conflicting
history may no longer be observable. Matching scans do not establish
broker provenance, all acknowledgments, physical multi-host operation,
durable ACK survival or external exactly-once effects. A timeout,
policy change, missing row or inconsistent scan requires investigation,
not automatic resume, cleanup, checkpoint replacement or new journal.
Ordinary capture is unchanged.

## Regression coverage

Real pinned NATS fixtures verify exact repeated mapping, interleaved
subjects, loss of the first, middle and final selected rows, a conflicting
earlier payload despite an otherwise matching ACK floor, committed
unacknowledged data, and exclusion of unselected suffixes. Every case
checks preservation of committed and staging bytes and unchanged ACK
floor. CLI tests verify exclusive action admission. The existing
JetStream CI gate includes the complete broker policy suite.
