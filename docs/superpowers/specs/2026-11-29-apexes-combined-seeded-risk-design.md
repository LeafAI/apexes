# F04.05 — Combined seeded risk qualification

## Contract

Select a durable market-risk receipt and durable circuit-risk
receipt, each with its independently retained digest. Require
one common independently selected execution receipt, actual
transition, opening marks and actual opening/closing risk
handoffs, and the same exact coherent boundary. Refuse
mismatched selected digests, execution/transition/handoff
digests, closing cursor or execution fill prefixes before
fresh qualification. Agreement alone is not qualification.

Independently requalify each complete selected receipt against
the common evidence using separate strategy instances. Neither
a structurally valid resealed receipt nor equality of the shared
digests substitutes for complete independent requalification.
The component APIs verify exact boundary, owner, predecessor
and opening mark selection as part of fresh reissuance.
Return nothing if either component fails.

Cross-check both actual closing slot sets against one independently
selected and qualified closing risk handoff, including separate
loop-local market state. Validate the complete registered snapshot
and require known alias topology and supported slots. Return
distinct market and circuit actual/projected evidence and both
selected component digests, exact owner/predecessor/boundary and
opening mark digest. Enumerate all unprojected registered slots
with original role, index, alias and kind (limit, margin, symbol
venue list, self-trade prevention). Do not report their progression
as qualified or combine circuit and market state into runnable risk.
The combined projection does not infer hypothetical execution,
admission decisions, actual causal equity or live trip resets.
No restoration or de-risking authority.

## Evidence

Extend the existing two independently preserved PostgreSQL-backed
managed multi-asset executions, including the independently configured
loop-local market monitor case. Reopen both component receipts
under their independently retained digests. Compare combined
output to the separately checked projections, shared exact boundary,
owner and predecessor, selected component and opening mark digests.
Verify exact unprojected limit and margin slots and shared margin
alias; repeat fresh qualification. Refuse wrong selected market
or circuit digest, resealed false market and circuit states with
valid selected digests, and incompatible resealed closing handoff
digest. Existing individual witness tests and cold-risk refusal,
claim and boundary checks remain unchanged.

## Verification and limits

356 risk/OMS/EMS/live-trading tests with disposable PostgreSQL,
zero failures or ignored; strict workspace Clippy, formatting
and diff checks with Rust 1.99.0 locked. Managed exchange and
market evidence mocked. Full workspace build/test, remote CI,
independent review and real-exchange qualification outstanding.
Limit/margin progression remains unqualified by this API.

## Next

Seal a bounded canonical durable combined seeded-risk witness
binding both selected component digests, common execution and
actual risk handoffs, exact coherent boundary, complete separate
actual/projected state and explicit unprojected registration
coverage. Require independent digest selection, create-new
persistence and fresh complete combined qualification before
comparison. Preserve flat-only successor admission and startup
authority gates.
