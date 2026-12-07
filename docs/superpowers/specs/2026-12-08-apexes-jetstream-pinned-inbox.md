# Durable consumer policy selection in local inbox (#240)

The independently retained policy fingerprint is also part of the
durable local inbox identity. Without this binding an operator could
change a selection JSON to a newly observed policy (or omit the pin)
and accidentally reopen an existing journal under a different
stream/consumer incarnation.

## Journal formats and admission

Version 1 remains byte-for-byte compatible with the original journal
encoding. It has no policy field and accepts only an unpinned local
selection and consumer. Version 2 adds a canonical lowercase SHA-256
policy selection to the same atomic committed snapshot as the retained
event prefix. It requires the independently selected original digest on
creation, reopen, direct delivery commit, capture and tail admission.
The stored value alone never authorizes a new broker bind. The finite
operator and engine use the same selection JSON for both local and
broker admission.

A missing, changed, invalid or contradictory selection refuses before
discarding a staging file or modifying committed journal bytes. There is
no implicit version migration, promotion, downgrade, replacement or
pin refresh. An old version-1 journal cannot be upgraded by simply
adding policy_sha256 to the selection. Existing journals require a
separate independently qualified migration procedure; none is provided
in this increment. Do not discard a journal or create a new one for an
already acknowledged consumer merely to bypass a refusal.

Local-only prefix readers can read a version-2 journal with the
matching independently selected pin without contacting the broker.
This establishes local selection consistency, not actual broker state.
An unpinned observer that sees matching metadata is not a pinned
consumer; its delivery cannot be committed to a pinned journal. A
newly selected replacement consumer is likewise refused, even when
scope, durable name and payload are otherwise compatible. Conversely a
pinned consumer cannot extend a legacy journal without explicit
migration. Capture checks the pairing before requesting deliveries;
direct commit refuses mismatched delivery identity before persistence
or ACK. Existing broker policy checks remain point-in-time checks.

## Verification and limitations

The local regression tests preserve exact legacy bytes, prove version
2 retains its pin during append and replay, reject malformed versions
and pins, preserve staging on wrong selection, and latch continuity
failure after an opened snapshot is changed. Isolated real NATS cases
exercise exact unacknowledged replay across reopen, unpinned delivery
refusal with no ACK, replacement consumer refusal before a tail pull,
and pinned tail replay/extension.

The snapshot is not tamper-proof against a privileged local writer that
also controls the independent selection. It is not an externally
attested snapshot or protection against all possible rollback of the
entire directory. The policy pin cannot prove physical broker identity,
continuous policy history, distributed ownership, durable ACK survival,
complete retention, or exactly-once external effects. The cooperating
local lock and exact byte continuity checks retain their existing
scope. Physical multi-host qualification remains open.
