# Joint selected outage and replay support (#240)

The selected synthetic outage campaign and version-two qualification index now
retain an ordinal-bound joint cohort view of the already verified observations.
Neither the selected receipt schemas nor the qualification collector changes.

For every selected receipt, classify the stream and durable-consumer named
leader paths from before outage through recovered and final boundaries.
Join these classes to recorded final-to-post-replay endpoint changes for both
roles, replay admission and terminal relation to retained role labels, and the
replay consumer's admission-to-terminal endpoint change. These comparisons
are discrete named-label comparisons, not continuous leadership history.

Only actually supported joint cells are emitted, in canonical class order,
with their exact selection ordinals. Each cell has version and redelivery
inventories and exact timing counts, sums, squared sums and extrema.
The dense outage-class pair and final-to-post-role-change projections retain
empty cells. Legacy version-one receipts have neither replay boundary; version
two has post-replay but no admission. Missing boundaries have a distinct
class, and creation duration only contributes for version three. A recorded
zero is not empty support.

The index rebuilds the joint observations from separately validated
receipt-local and replay-boundary inventories, verifies ordinal, final labels
and timing agreement, checks strict tree equality and reconciles the class
and endpoint-change projections. No join across campaigns or receipts based
on label coincidence is made. Selection ordinal is not execution order.

The added report is bounded to four selected rows and does not estimate
availability, failure frequency, causality, independent execution or
production readiness. Issue #240 remains open for external evidence.
