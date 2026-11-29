# F04.05 — Durable seeded-risk successor continuity witness

## Contract

Issue only after fresh complete seeded-risk successor qualification
using both independently selected remaining actual risk receipts,
aggregate and original market/circuit components, opening mark and
execution receipt, actual transition evidence, wallet collections
and actual risk handoffs. Retain all eleven selected/qualified
digests per run, exact predecessor and coherent boundary (including
scope, journal and capture digests), common owner and a canonical
configuration digest covering sorted strategy parameters, instruments,
conversion scope, independently configured registered and local risk
and margin tiers. Retain the independently inspected actual shared
registered/local risk and margin-tier state digest, and prior closing
capture, retention and next opening capture timestamps, together with
each run's opening collection start/completion and closing
inspection completion.

Use a versioned domain-separated SHA-256 canonical receipt bounded
to 64 KiB. Reference independently retained original evidence
instead of duplicating potentially large risk witnesses. Refuse
invalid digests, repeated witness digests, equal run scopes,
nonadvancing or unlinked checkpoints, nonexecuted boundaries and
inconsistent collection/handoff chronology. Full actual state,
separate counterfactual projections, and exchange/ledger evidence
remain in the independently selected original receipts and sources.
Structural validation is not qualification of these originals.

Use existing bounded canonical read and fsynced create-new write
helpers. A read under a selected digest does not confer provenance.
Fresh requalification requires both complete original run selections
and the independently retained successor receipt digest; rerun
complete successor qualification and require exact whole receipt
equality. Neither an actual-state digest nor a counterfactual
projection authorizes runtime restoration or de-risking.

## Evidence

Extend the managed two-store seeded-risk successor fixture. Seal,
retain, reopen and freshly requalify the receipt; confirm both exact
boundaries and reproducible issuance. Refuse overwrite, wrong
selected digest, noncanonical and oversized files. Independently
reseal duplicate witness, duplicate scope, broken checkpoint link,
late retention and malformed configuration digest; structural
validation refuses. Independently reseal plausible but false
configuration, actual handoff-state, component or actual opening
handoff digest. Reading with the substituted digest may succeed,
but fresh qualification against original selections refuses.
The two independently executed negative successor runs with
counterfactual opening state or repeated exchange trade identities
cannot issue a successor receipt. Preserve original claim/boundary
checks, existing dedicated nested-fixture stack and ordinary
regression stacks.

## Verification and limits

358 risk/OMS/EMS/live-trading tests with disposable PostgreSQL,
zero failures or ignored; strict workspace Clippy, formatting
and diff checks with Rust 1.99.0 locked. Exchange evidence mocked;
positive successor remains registered-only and flat Spot. Full
workspace build/test, remote CI, independent review and real-exchange
qualification remain outstanding. No inference about unseen inter-run
activity, actual cold causal equity, hypothetical execution or
runtime restoration.

## Next

Qualify a bounded sequence of at least three independently preserved
flat executed boundaries using independently selected durable
successor links and all original evidence selections. Require exact
shared middle-run evidence, actual handoffs, ordered collections and
wallet/ledger continuity, and global execution identity disjointness
including nonadjacent runs. Freshly qualify every link and refuse
missing, reordered, duplicated or substituted links. Keep each
counterfactual projection separate and preserve all startup gates.
