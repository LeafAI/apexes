# 10.2 — Offline review of selected Grafana wall receipts

The synthetic Grafana provisioning and datasource drills produce two JSON
summaries. This increment adds an offline, read-only review that accepts
only an explicitly selected pair of receipt SHA-256 digests and reconciles
their recorded claims against the dashboard and rule files in the trusted
checkout. It does not connect to Grafana, Prometheus or any live service.

## Selection and review

- Require the two exact receipt basenames, distinct lowercase SHA-256
  values, singly linked regular files and bounded reads. The reviewer
  keeps the evidence and checkout directories pinned through final
  identity and content checks. It rejects duplicate JSON keys, unknown
  schema fields, non-integer receipt numbers, and boolean/integer aliases.
- Reproduce the file-provisioning transformation of the original engine
  dashboard and compare its prepared bytes with the recorded digest.
  Compare each of the four other dashboard models against its recorded
  source digest. Check all five identities, panel counts, provisioning
  flags and editability. The reported save capability is a boolean
  observation, not proof that saving is possible or impossible.
- Require exactly the synthetic proxy datasource identity and its seven
  recorded anonymous protected-route refusals.
- Reconcile all seven selected dashboard/panel/ref combinations, the
  expression digests, datasource UID, job and family scopes and seventeen
  recorded series against the fixed review contract. Refuse missing,
  duplicated, reordered or unexpected query rows, mismatched values or
  synthetic qualification overclaims. Invalid cache occupancy is absent,
  not replaced with a healthy zero.
- Recheck the exact three fixture and wall-rule file digests. The selected
  model and rule bytes are supplied by the trusted checkout, not paths
  provided by the evidence itself.
- Preserve the two receipt digests and all verified recorded query rows
  in the review output, while explicitly keeping unverified claims false.

## Reproduction

Use the exact source revision that generated the receipts and select
their SHA-256 digests independently from the retained evidence. For
example, with the two expected receipt files in a directory:

```bash
python3 -B scripts/review_wall_receipts.py \
  --root qualification-evidence \
  --provisioning-sha256 "$SELECTED_PROVISIONING_SHA256" \
  --datasource-sha256 "$SELECTED_DATASOURCE_SHA256"
```

The command emits a complete JSON review only on success; otherwise it
returns nonzero without emitting a positive summary. It never modifies
the input files or reaches the network. CI computes the two digests of
its freshly emitted artifacts, runs the review, and retains all three
JSON files. That CI self-selection verifies integration and consistency;
it is not independent external selection or attestation.

Run the deterministic offline regressions:

```bash
python3 -B -W error::ResourceWarning -m unittest discover -s scripts \
  -p test_review_wall_receipts.py -v
```

## Limits

A successful review proves only that the selected retained summaries
have the expected recorded contracts and checkout digest bindings.
It cannot establish that the two receipts came from the same run,
authenticate the raw API response or reconstruct per-sample timestamps
that were not retained. It cannot attest to the independent execution
of the producer, the semantics of the PromQL rules, a synchronized
clock, actual browser behavior, production access, external paging or
deployment authorization. The Grafana and Prometheus versions are
recorded receipt assertions; the review is not binary provenance.
Issue #244 remains in progress pending its operational acceptance.
