# Selected JetStream qualification index (8.3)

Issue #240 remains in progress. The index independently validates selected
synthetic recovery and external failover contracts under one bounded evidence
selection. It does not run brokers, authenticate an operator, or establish
that the selected executions actually took place.

## Selection layout

The operator retains the exact bytes of the two existing component manifests
and their selected receipts under one directory. No files are discovered
recursively. The existing external campaign retains its root-relative layout.

```text
qualification.json
synthetic/
  suite.json
  partition.json
  python_tls.json
  rust_tls.json       # optional; only opened when selected
  crash.json
  outage.json
campaign.json
batch-01/
  run-01/
    manifest.json
    qualification-preflight.json
    qualification-evidence.json
  run-02/
    ...
  run-03/            # optional
batch-02/            # optional, runs 04 through 06
```

The index manifest has exactly three fields:

```json
{
  "schema_version": 1,
  "kind": "selected_jetstream_qualification_index",
  "sha256": {
    "synthetic_suite": "<SHA-256 of synthetic/suite.json>",
    "external_campaign": "<SHA-256 of campaign.json>"
  }
}
```

Replace the placeholders with lowercase hexadecimal SHA-256 digests of
operator-selected component manifest bytes. Independently retain the digest
of the index itself. A digest computed from a newly received untrusted file
is not a substitute for independently selected evidence.

```sh
python3 -B scripts/review_jetstream_qualification_index.py \
  --root "$selected_evidence_directory" \
  --sha256 "$independently_retained_index_sha256"
```

## Admission and lifetime

The existing strict decoders reject duplicate keys and noninteger JSON
numbers. The index requires both source classes, four or five synthetic
receipts, and two through six separately selected external runs. Including
the index and two component manifests, at most 26 files are selected.
Their digests must be globally distinct. Every selected leaf is opened as
a singly linked regular file without following symbolic links, and all
selected file identities must be distinct.

The root, child directories and every selected descriptor stay open until
both component reviewers and the final recursive byte and identity recheck
have succeeded. The existing directory limits remain unchanged. All external
receipt leaves are pinned before any synthetic receipt is interpreted.
The final recheck is not an atomic filesystem snapshot, and no assertion is
made about unselected files or concurrent modifications after review.

The index does not accept previously generated summary JSON as evidence.
Both component reviewers revalidate source receipts against the selection.
Failure yields no partial JSON and a generic refusal on stderr.

## Coverage and non-claims

Named nodes are labels, not shared physical machines. The summary records
synthetic partition and TLS isolation counts separately from external
restart and consumer-leader restart counts. It never sums cross-source
counts into a physical-host or failover count. External target-survivor
matrices and per-run replay lengths remain separate from synthetic replay
lengths.

The gap inventory identifies missing named targets, missing Rust TLS
receipts and missing external stream/consumer target-survivor pairs.
It also explicitly lists evidence outside the selected contracts:
physical-host attestation, external authenticated TLS recovery, complete
external cluster outage, external capacity refusal, immediate-crash and
power-loss durability, continuous history and deployment approval.

Even a complete external target-survivor matrix does not establish
production qualification or fill missing synthetic coverage. No broker
addresses, server IDs, credential values or raw receipts are printed.
All production, independence, continuity and deployment flags are false.

## Validation

The offline suite covers maximum and minimum selections, source-specific
coverage, malformed nested contracts, duplicate digests, missing receipts,
symlink/hardlink/FIFO refusal, cross-source mutation before and after
review, optional Rust receipt exclusion and CLI refusal. The tests are
included in the existing pinned-dependency JetStream CI check. Fixtures
are synthetic and are not evidence of real multi-host operation.
