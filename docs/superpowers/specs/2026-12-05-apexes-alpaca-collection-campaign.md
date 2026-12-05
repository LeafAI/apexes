# Selected Alpaca IEX collection campaign (1.4.1)

Issue #236 remains in progress. This offline review combines two through four
separately selected bounded collection directories. It checks exact retained
bytes and nested collector contracts without collecting market data, accessing
credentials, or making network requests.

## Selection

Retain the existing single or reconnect collection directories and place
them under the following explicitly selected names:

```text
campaign.json
collection-01/
  selection.json
  observation.json
  startup.json
collection-02/
  selection.json
  reconnect.json
collection-03/        # optional
collection-04/        # optional
```

Each collection may use either supported mode. No recursive discovery is
performed. The campaign manifest contains exactly these fields:

```json
{
  "schema_version": 1,
  "kind": "alpaca_iex_selected_collection_campaign",
  "collections": [
    {"ordinal": 1, "selection_sha256": "<first selection.json digest>"},
    {"ordinal": 2, "selection_sha256": "<second selection.json digest>"}
  ]
}
```

Replace placeholders with independently selected lowercase SHA-256 digests.
Ordinals are contiguous from one. Retain the exact campaign manifest digest
separately from the files being reviewed.

```sh
python3 -B scripts/review_alpaca_collection_campaign.py \
  --root "$selected_campaign_directory" \
  --sha256 "$independently_retained_campaign_sha256"
```

Valid negative collections are retained and reviewed; a successful offline
review is not a successful data acquisition or deployment gate.

## Bounds and evidence lifetime

The outer selection permits at most four collection directories and 13
selected files including the campaign manifest. Nested selection and receipt
bounds remain unchanged. The aggregate requested observation duration and
row budgets cannot exceed four times the single-collection limits.
Every selected manifest, report and startup trace must have a distinct
digest and file identity. Repeated binary digests are permitted because
they describe collector content, not selected receipt identity or separate
execution identity.

All selected leaves are pinned before any report contract is evaluated.
Descriptors remain open until the complete campaign passes the final
recursive content and identity recheck. Symbolic links, multiply linked
files, nonregular leaves, duplicate keys and unsupported numeric types
are refused. This is not an atomic filesystem snapshot and does not
establish what happened before or after review.

## Accounting and limitations

The reviewer independently validates every nested collection's mode, scope,
invocation limits, exit status, observation and startup trace or reconnect
contract. It counts recorded admissions, connections, stop causes, startup
attempt failures, and terminal limit/slow-client refusals separately.
Wall-clock differences between selected collections are signed diagnostic
values, not measurements of reconnect delay. Selection order is not
verified chronological order.

Trade identity comparisons are confined to the selected symbol. The first
occurrence in selection order establishes the comparison fingerprint.
Rows repeating an ID within the first occurrence collection are separate
from rows repeating an earlier collection's ID. Nested reconnect epochs
are attributed to their containing collection for this accounting. Exact
decimal and timestamp units are inherited from the normalized observation
reviewer. No rows are removed and raw trade identifiers are not emitted.

The coverage report explicitly identifies missing collection modes,
positive observations, rate/capacity refusals and symbols with no records.
A later admission following a refusal is not proof of rate-limit recovery.
Neither binary execution, independent provenance, source completeness,
continuity, live reconnect behavior nor production authorization is
established by this selection.

## Verification

Offline regression tests exercise mixed modes, positive and negative
collections, signed wall-clock diagnostics, cross-collection repeated
identities, nested invocation mismatch, duplicate digests, descriptor
lifetime, unsafe files, optional selections and generic CLI refusal.
The existing Alpaca CI test group runs the campaign suite. Fixtures are
synthetic and do not establish actual Alpaca access or feed completeness.
