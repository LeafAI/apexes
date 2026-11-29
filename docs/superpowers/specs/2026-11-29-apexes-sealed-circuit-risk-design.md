# F04.05 — Durable seeded circuit-risk witness

## Contract

Issue only from fresh independent seeded circuit-risk inspection
using the selected execution receipt, opening marks and actual
opening/closing risk handoffs. No caller-supplied projection
establishes qualification. Bind version, owner, predecessor,
exact coherent checkpoint boundary and journal/capture digests,
selected opening mark digest and collection time, quote asset,
complete ordered fill prefixes, execution and transition digests,
actual risk handoff digests, exact logical callback cursors and
retained position/balance rows, actual unpriced balance sum,
hypothetical marked-equity inputs and mark-source timestamps,
and separate actual/projected circuit slot snapshots.

Use domain-separated SHA-256 over canonical bytes. Bound files
to 16 MiB, observations and fill callbacks to 8192 each, callback
position/balance/valuation/source rows to 128 each, circuit
slots to 128 per role (256 total), and original alias identifiers
below 512. Require a positive executed boundary with advancing
cursor, valid digests and consistent collected/closing time.
Require complete unique fill IDs and exact callback order,
nonzero logical observation prefix, nondecreasing applied-fill
prefix within its observation batch, exact ordinal relative to
the predecessor and consistent equal-cursor timestamps.
Preserve the existing logical-prefix rather than wall-clock
valuation scope.

Check bounded canonical position and balance rows, matching
fill-symbol position quantity and exact checked unpriced sum,
exact nonzero valuation balance rows, unmarked quote and
positive bounded marks elsewhere, one matching source per
mark and causal five-minute freshness. Verify exact marked
equity arithmetic. Preserve role/index/alias identities and
canonical order, valid circuit snapshots, equal limits and
symbol trips, shared alias consistency, unchanged standalone
pre-trade state and unchanged account trip without a floor.
Require an actual in-trade circuit slot.

Use existing bounded read and create-new fsynced receipt
persistence. Require an independently retained digest and
canonical encoding. Reading checks structural consistency and
integrity only: fresh complete qualification must reproduce
the entire receipt before comparison. No runtime restoration,
hypothetical order execution, trip reset or de-risking authority.

## Evidence

Extend both managed multi-asset execution cases from PR #194.
Seal the exact independently checked callback and circuit
projection; verify canonical reopening and complete fresh
requalification, wrong digest and overwrite refusal.
Recompute the domain digest after changing a mark source time
within its freshness window, or consistently changing both
aliased hypothetical closing account trips. The resulting
structurally consistent alternatives reopen under their own
digest but fail fresh requalification. Reject altered equity,
actual unpriced sums, quantities, out-of-range application
prefixes, reordered or missing callbacks and inconsistent
shared aliases even when resealed. Refuse noncanonical and
oversized files. Fresh issuance reproduces the original
witness. Existing market witness and execution witness tests,
actual cold-risk refusal and immutable claim/boundary checks
remain unchanged.

## Verification and limits

356 risk/OMS/EMS/live-trading tests with disposable PostgreSQL,
zero failures or ignored; strict workspace Clippy, formatting
and diff checks with Rust 1.99.0 locked. Managed exchange and
market evidence mocked. Full workspace build/test, remote CI,
independent review and real-exchange qualification outstanding.
The actual circuit floor remains an unpriced wallet-balance sum.
Counterfactual floor inputs use marked equity at logical
observation prefixes, not independently measured callback times.

## Next

Qualify coherent combined seeded market/circuit risk inspection
from independently selected and freshly requalified durable
market and circuit witnesses sharing the same execution, opening
marks, actual risk handoffs and coherent boundary. Preserve
registered slot identities and separate actual/projected evidence.
Explicitly distinguish unqualified limit/margin progression
and hypothetical execution. Maintain flat-only successor admission
and all runtime authority gates.
