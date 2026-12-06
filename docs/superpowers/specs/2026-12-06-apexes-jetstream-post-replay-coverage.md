# JetStream selected complete-outage post-replay boundary (#240)

The same-host three-replica outage drill records a version-2 receipt.
The existing pre-outage, recovered, and pre-replay durable cursor
observations are unchanged. The new boundary retains the result of
the independent replay consumer's replicated cursor observation,
rather than discarding it.

After the original durable acknowledges sequences 1 through 4 and
the replay consumer independently acknowledges the same sequences,
require an empty replay fetch and all three current replicas of that
consumer, with stream ack floor 4, zero pending acknowledgments and
zero unconsumed messages. Re-observe the original durable and retained
stream after replay, requiring all three current replicas in each
role, the four original stream messages and the unchanged acknowledged
cursor. Require another bounded empty fetch on the original durable.
Only successful observations permit emission of the new receipt.

The post-replay record names separate stream, original durable, and
replay consumer leaders and followers. Leadership may legitimately
change between observations. Empty-fetch markers are exactly true and
describe successful bounded checks, not a promise of future silence.
These are sequential broker observations, not an atomic snapshot.

The strict reader accepts both historical version 1 and version 2.
Version 1 cannot be relabeled as version 2 or contain extra fields.
A v1 receipt retains its original supported contract, but the new
boundary is explicitly absent. The synthetic recovery suite and its
index preserve this distinction. The campaign reports versions in
selection order, covered selection positions, missing legacy counts,
role marginals, exact joint named-leader triples and five agreement
classes. The index rebuilds these aggregates with exact scalar types
and exposes the missing post-replay boundary separately from its
other coverage gaps. No campaign or index manifest schema changes.

All selected bytes remain pinned through review. The campaign's
selection order is not execution order. Named labels do not establish
physical host identity or continuity between receipts; a mixed
campaign cannot claim the new boundary for a legacy receipt. These
observations do not prove independent execution, immediate crash
durability, host power loss, physical multi-host operation, production
availability or deployment authorization.

Offline regression tests exercise both versions, malformed fields,
replica and cursor mismatches, all named leader triples, mixed
selection positions, digest mutation and injected new boundary
failures. The pinned live NATS 2.15.3 qualification executes the
version-2 producer and its selected receipt reviewer.
