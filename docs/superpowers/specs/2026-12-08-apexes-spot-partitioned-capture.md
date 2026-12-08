# Bounded partitioned Spot trade history capture (#267)

The existing Spot capture and offline reconciliation refused a saturated
1000-row response rather than mistaking it for complete history. A busy
symbol could therefore require an independently exported smaller OMS
window even when subdivision of the exact original window was possible.

## Explicit selection

The capture configuration now accepts an optional Boolean
`partition_saturated_pages`, defaulting to false. It is part of the
independently pinned configuration bytes and applies to both existing
HMAC and Ed25519-agent credential selection. No change is required to
the OMS selection, database exporter, credential scope, fixed endpoints,
read-only methods, or original exact UTC half-open window.

When enabled, each selected symbol starts with the entire window.
A saturated valid 1000-row response is not a retained page. Bisect its
half-open interval at an integer millisecond; query the two disjoint
children with inclusive API end times. A saturated single millisecond
is refused, as are malformed pages, exhausted request or partition
budgets, or an inconsistent capture. Empty leaves remain explicit
evidence. Each saturated-parent trade must appear with identical
canonical wire fields in a retained leaf. Missing or changed parent
observations refuse the capture rather than silently disappearing.
This check uses bounded in-memory row digests, not retained parent
responses.

At most 512 trade queries (each using the existing time query), 256
retained leaves, 64 MiB of retained page bytes, and 50,000 retained
trade identities are admitted per capture. Both reviewers share the
retained byte/row bounds, including legacy inputs. The existing
per-page byte and symbol bounds remain. These are cardinality and
memory bounds, not a hard overall network deadline. A refused
capture publishes no completed directory.

## Replay and custody boundaries

Partitioned captures use manifest schema version 2. Every selected
symbol's intervals must form a complete disjoint cover of the original
window: no gaps, overlaps, missing edges, or saturated leaves. Each
response retains its exact raw bytes under
`SYMBOL.START_MS.END_INCLUSIVE_MS.json` and the manifest pins its
digest and exact query boundaries. Legacy version 1 manifests retain
the original single-page-per-symbol requirement and filenames.

Aggregate and per-trade comparison share admission of every page,
including symbol/time scope, exact digest, bounded totals and
cross-partition trade-ID uniqueness within a symbol. Identical
numeric IDs in distinct symbols remain independent. The receipts
identify exact partition boundaries and report differences rather than
inferring a match from counts alone. Detached Ed25519 review attestation
replays the same partitioned receipt from all independently pinned
inputs; a changed partition fails verification. No signature
domain, authorization, or trading operation is added.

The observed-parent consistency check occurs at capture time. Since
saturated parents are not retained, the offline reviewer cannot
independently replay that check. Neither geometric interval coverage,
a non-saturated page, an observed-parent consistency check, nor a
local signature establishes exchange-source authenticity, account
mapping, complete exchange coverage, regulatory certification or
external reconciliation. Live multi-page capture and independent
custody qualification remain open. Use the read-only selected
credential and an independently reviewed closed interval.

## Verification

Tests exercise native page saturation, exact millisecond boundaries,
explicit opt-in, unsplittable saturation, query and retention limits,
parent disappearance/change, invalid pages and interval manifests,
duplicate identities, deterministic replay order, exclusive publication,
CLI aggregate and identity comparison and real detached Ed25519
signature preparation/verification. Existing legacy capture, aggregate,
identity and signature tests remain applicable.
