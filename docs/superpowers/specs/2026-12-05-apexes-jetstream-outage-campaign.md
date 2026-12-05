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
