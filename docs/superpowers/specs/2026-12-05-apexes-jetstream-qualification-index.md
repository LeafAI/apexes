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

## Version 2: selected repeated complete-cluster outage campaign

The version 1 manifest and output remain supported unchanged. Version 2
requires exactly one additional component, `outage_campaign`, in the
`sha256` object. It must select the digest of the existing repeated
complete-cluster outage campaign manifest in a fixed child directory:

```text
qualification.json
synthetic/          # existing recovery suite, including its one outage receipt
campaign.json       # existing external failover campaign
batch-01/
batch-02/           # optional
outage-campaign/
  campaign.json
  run-1.json
  run-2.json
  run-3.json        # optional, selected by manifest
  run-4.json        # optional, selected by manifest
```

Use the same review command and independently retained index digest. For
example, the version 2 manifest has the following exact shape:

```json
{
  "schema_version": 2,
  "kind": "selected_jetstream_qualification_index",
  "sha256": {
    "synthetic_suite": "<SHA-256 of synthetic/suite.json>",
    "external_campaign": "<SHA-256 of campaign.json>",
    "outage_campaign": "<SHA-256 of outage-campaign/campaign.json>"
  }
}
```

The campaign must select two through four distinct outage receipts. No
receipt or manifest may be reused across any selected component, including
the single outage receipt in the existing suite. All files are pinned
before reviewing any underlying receipt, and all selected bytes and
identities are rechecked after the final review. Version 2 adds at most
five selected files, for at most 31 in the index. Existing descriptor
depth, child and leaf limits do not change.

The output includes a version 2 schema marker, the selected outage receipt
digests, and a separate outage-campaign coverage section. It records
stream and consumer before/recovered leader label histograms, exact
observed transitions (including unchanged leaders), unobserved distinct
label pairs, redelivery counts by selection, and recorded quiescence and
signal-dispatch extrema. Transition counts must agree with both marginal
histograms and the recorded number of changed leaders. Missing label
pairs are coverage gaps, not failed attempts.

No counts are added across the suite, external campaign, and outage
campaign. The repeated synthetic observations do not close external
outage, physical-host, immediate-crash, or production qualification gaps.
They do not establish representative sampling, independent trials, a
failure probability, an availability SLO, or a shared execution or
cluster. No execution order is implied by the selection order.

The existing baseline closure can bind either version of the index
without changing its input manifest schema. When it selects version 2,
the closure review output uses version 2 and carries the same explicit
false claims; the repeated receipts participate in the global digest and
identity checks, including against baseline and example files. The
maximum closure inventory increases from 40 to 45 files.

The additional offline tests exercise both versions, minimum/maximum
selections, matrix accounting, strict manifest roles, missing selected
files, cross-source duplicate digests, symlinks/hardlinks/FIFOs,
cross-component mutation, no-partial-output refusal, and baseline closure
integration. Fixtures demonstrate the contracts only, not real physical
multi-host execution.
