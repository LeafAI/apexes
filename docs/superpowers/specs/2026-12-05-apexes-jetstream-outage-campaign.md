# Selected JetStream outage campaign

Issue #240 / feature 8.3 remains in progress.

## Purpose and boundaries

The complete same-host outage drill creates a disposable three-replica cluster,
kills all three processes, restarts the retained stores, and verifies recovery
of the original durable consumer and stream. A campaign repeats that drill
between two and four times with fresh disposable cluster instances.

This is synthetic same-host evidence, not a physical multi-host test,
independent execution attestation, failure-rate estimate, or production
availability SLO. It authorizes no deployment.

## Collection and review

Use the pinned NATS Server 2.15.3 executable and nats-py 2.17.0 dependency
already required by the single-run qualification. With that dependency on
PYTHONPATH:

    python3 -B scripts/qualify_jetstream_outage_campaign.py \
        --nats-server /path/to/nats-server --runs 2 --output /new/private/campaign

The destination must not already exist. Each accepted run is saved as
run-N.json. Collection refuses invalid or repeated receipt bytes and removes
its incomplete output on failure or cancellation. It publishes campaign.json
after validating every receipt. Preserve the manifest digest separately.

    python3 -B scripts/review_jetstream_outage_campaign.py \
        --root /new/private/campaign --sha256 <selected-manifest-digest>

The reviewer opens fixed names with descriptor-pinned reads, checks selected
SHA-256 values, rejects duplicate selections, validates each original outage
contract, and rechecks evidence before releasing descriptors. It aggregates
observed leader counts, leader changes, delivery attempts, minimum quiescence
and maximum signal dispatch duration. Receipt order is a selection, not
proof of execution chronology.

## Diagnostics

The single-outage drill reports the operation or recovery boundary on
timeouts without printing credential-bearing exception text. Mutation
operations are not retried ambiguously. Existing message identity,
acknowledgment, replica convergence and replay requirements remain unchanged.

## CI

The regular JetStream script executes the campaign's offline regression
tests. To additionally execute the two-run live collection and offline review,
set APEXES_JETSTREAM_OUTAGE_CAMPAIGN=1 when invoking scripts/check_jetstream.sh.
Temporary CI evidence is removed with the existing cleanup trap. For retained
local evidence, invoke the campaign collector directly as shown above.

A passing campaign does not complete issue #240 or qualify real multi-host
transport recovery.

## Repeated outage selection in the qualification index

The standalone reviewer also emits exact stream and consumer
before-to-recovered named leader transition matrices. The diagonal
counts observations with an unchanged label, not absent recovery. The
off-diagonal counts agree with the reported number of changed leaders.
These are bounded counts of selected receipts, never estimates of
failure frequency.

A version 2 [qualification index](2026-12-05-apexes-jetstream-qualification-index.md)
can select this campaign alongside the synthetic suite and external
failover campaign. Do not reuse the suite's outage receipt in the
campaign; the combined index requires distinct selected digests and
file identities. The combined reviewer does not consume standalone
summary JSON; it reopens and validates the selected source receipts
and holds their descriptors through final cross-component rechecks.

## Three-boundary leadership observations

The campaign reviewer additionally preserves stream and consumer named
leaders at the three already-validated receipt boundaries: before the
outage, after recovery, and after final replay/acknowledgment checks.
No collector, receipt schema, or selection manifest change is needed.
The qualification index's v2 result includes the additive diagnostics;
its v1 selection and output remain unchanged.

For each role the observed path inventory coalesces identical triples in
canonical node-label order. Its before-to-recovered projection must match
the existing dense transition matrix exactly. The reviewer reports the
recovered-to-final and before-to-final projections, final label counts,
and a partition of paths into five mutually exclusive classes:

- unchanged at all three boundaries;
- changed at recovery only;
- changed at the final boundary only;
- recovered to a different label, then observed the initial label again;
- three distinct observed labels.

An unchanged label does not prove an election did not occur. A changed
label does not count intervening elections or prove that a named server
retained its identity. These observations never measure continuous
leadership, failover duration, or production availability.

### Receipt-local pairing

Independent stream and consumer path histograms lose their association
with each other. The campaign therefore retains one bounded observation
per manifest selection, including both paths, the pending message's
recorded delivery count, quiescence and signal-dispatch measurements.
The index validates exact ordinal coverage, both role histograms, delivery
ordering and timing extrema before producing joint matrices. It reports
named stream/consumer leader pairs at each boundary, the joint path-class
matrix and observed three-boundary same-label patterns. Selection
ordinals refer to `selected_outage_receipts`, not execution chronology.

The gap inventory lists final labels and joint pairs not present in the
selection. Missing pairs are diagnostic gaps, not failed contracts or a
requirement to manufacture every possible combination. No causal link
between leadership and delivery attempts is established. The index does
not merge these observations with external runs or the synthetic suite,
and the baseline closure preserves the same nested evidence without
adding stronger claims.

The inputs remain the original pinned receipt bytes. Aggregates and
receipt-local observations are generated within the reviewer, not
accepted as externally supplied evidence. Regression tests exercise
projection consistency, malformed/duplicate paths, receipt-local
inventory and measurement mismatches, pairings with identical marginal
histograms, manifest binding and propagation into the baseline closure.

    python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p 'test*jetstream*outage*.py'

This extends the offline evidence review only. Issue #240 remains open;
independently witnessed physical multi-host recovery and operational
qualification are outside this change.

## Publication boundary

The collector stages its files in a private sibling directory under the
operator-controlled destination parent. The final output name is not visible
until all runs have passed receipt validation, the manifest is written, and
the complete digest-selected campaign has passed offline review. Files and
the staging directory are synchronized before publication. Linux uses
`renameat2(RENAME_NOREPLACE)`; macOS uses `renameatx_np(RENAME_EXCL)`.
Unsupported platforms/filesystems refuse publication rather than fall back to
an overwrite-capable rename. The parent must already exist.

A concurrent destination (including an empty directory or dangling symlink)
is preserved. Before publication, ordinary exceptions and cancellation clean
only the collector's known files in its original staging directory.
Unexpected entries or substituted directory identities are not recursively
removed. An abrupt collector termination may leave a hidden staging directory;
operators may inspect and remove abandoned staging directories after verifying
no collection owns them. A failure after publication, including parent
synchronization failure, is reported without deleting the complete result.
Review the published selection independently before use.

The parent is trusted operator-controlled storage, not a sandbox against a
malicious same-UID process. Synchronization is not a qualification of
filesystem power-loss durability, independent execution or broker persistence.
No production claim or receipt format changes.

The publication regression suite exercises prepublication visibility, complete
review, cancellation, collisions, file and directory substitution, descriptor
relative cleanup, unsupported rename, sync failures and digest preservation.
Run it using the pinned nats-py environment:

```sh
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_jetstream_campaign_publication.py
```
