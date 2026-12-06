# Receipt-local role equality topology (#240)

The selected synthetic outage campaign already verifies each pinned receipt,
its ordinal join, the observed stream/durable leadership paths, and replay
admission and post-replay boundaries. Preserve additional cross-role
relationships without treating node names as stable identities across runs.

The fixed ten slots record stream and durable labels at before, recovered
and final, replay admission, and the three post-replay labels. Version one
has neither replay boundary; version two has post-replay but not admission.
Canonical integer codes are assigned by first observed appearance within
each receipt only. Missing slots are null. At most four observed canonical
patterns are emitted, with their selection ordinals and exact support.

All 45 unordered slot pairs distinguish equality, inequality, and missing
support. Six stream/durable boundary comparisons distinguish both role
labels retained, only stream retained, only durable retained, a distinct
pair reversed, and neither retained otherwise. A reversal refers only
to labels at the two recorded endpoints, not a simultaneous swap.

Each cell preserves its ordinal inventory, receipt-version and delivery
counts, and exact observed duration moments including squared sums.
Missing observations are not different labels or zero-duration samples.
Reconstruct the entire report strictly in the qualification index and
reconcile independently verified role, replay-relation and transition
marginals. The campaign remains a bounded offline review of selected
synthetic evidence, not an external deployment qualification, independent
sampling, availability estimate or proof of causal leadership behavior.

Tests include permutations of all three labels, all role pair classes,
mixed receipt versions, exact moments, tampering, independent projection
checks and pinned selected-index review. Issue #240 remains open.
