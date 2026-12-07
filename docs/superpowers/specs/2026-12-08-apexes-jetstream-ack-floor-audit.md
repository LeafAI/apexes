# Read-only retained ACK-floor correlation (#240)

The independently selected consumer policy and prefix checkpoint prevent
silent replacement and detect rollback below the selected prefix. They
do not establish whether the broker has acknowledged a later message
whose local journal entry has been lost. The optional read-only ACK-floor
audit provides a bounded, point-in-time comparison of the broker's
reported ACK floor with the exact retained local payload.

## Selection and operation

Stop the existing cooperating inbox owner before inspection. Retain the
independently selected original policy SHA-256 and prefix_checkpoint in
the existing inbox configuration JSON. Invoke:

    apexes-jetstream-inbox --config inbox.json --timeout-seconds 3 --inspect-ack-floor

The command requires both original selections, the exact canonical
committed journal, and the existing cooperating local lock before making
a network connection. It does not open the journal for recovery cleanup
or remove an uncertain staging file. The audit cannot be combined with
creation, capture, policy observation or local prefix observation. It
uses the existing explicit broker connection and TLS configuration.

The broker principal must already have the scoped stream and consumer
INFO permissions needed by pinned admission and read-only permission
for the selected stream's message GET API. No automatic grant, admin
fallback, pull, publish, ACK or consumer reconfiguration is performed.
A denied or unavailable raw message refuses rather than guessing the
producer sequence from a broker counter. Granting raw stream reads may
expose other subjects in a shared stream; use a separately authorized
read-only audit principal and the minimum appropriate scope.

## Bounded comparison

The original independently pinned stream and consumer configurations and
incarnations are checked at each INFO sample. Three progress projections
must agree, and a nonzero ACK floor is read twice by exact stream
sequence. The operation is bounded by the explicit broker timeout. It
refuses contradictory counters, more than one outstanding ACK, observed
waiting pull requests, missing retained data, changing progress or
changing retained bytes.

The retained floor must have the selected stream/subject, a single
expected-stream and message-id header, and a canonical payload for the
selected producer scope. Decode the producer sequence independently of
the broker stream and consumer sequence numbers. Match its exact bytes
against the local committed journal. The floor cannot exceed local
high-water. A different valid payload or an acknowledged but locally
missing suffix refuses. The selected prefix digest and local continuity
are checked again before producing a result; a changed staging-presence
observation also refuses.

A zero reported floor yields no matched payload and does not assert
that a locally committed event was acknowledged. A nonzero floor can
match a local suffix outside the independently selected checkpoint; the
report explicitly distinguishes this from a floor within that checkpoint.
No payload bytes or credentials appear in the receipt. The command
consumes its read-only audit handle and pinned consumer; it cannot turn
the observation into a capture or ACK operation.

## Limits

The broker's floor is an observed counter, not a cryptographic proof of
all earlier acknowledgments, all retained messages, physical broker
provenance, stable history, distributed ownership or ACK durability.
INFO and raw reads are not an atomic fence. Changes between observations
may be invisible; a later operation may see another state. Even a
matching floor cannot prove there are no earlier missing or conflicting
messages. Retention expiry can make an otherwise valid journal
unverifiable, and a filtered stream may report a floor not attributable
to the selected producer. Refusal requires independent investigation,
not automatic rollback, retry, cleanup or restart. Ordinary capture
semantics are unchanged; the audit is explicitly opt-in. Physical
multi-machine qualification remains outstanding.

## Qualification

Isolated pinned NATS tests exercise exact readback within and beyond
the independently selected checkpoint, a committed unacknowledged
delivery, external ACK progress beyond local high-water, deleted
retained floor, conflicting exact bytes, interleaved stream subjects
and independent selection admission. Every positive and negative
case preserves the original committed journal and uncertain stage.
Engine selection and CLI parser tests verify admission and mutually
exclusive read-only flags. Existing stream policy and recovery
regressions remain in the hosted JetStream gate.
