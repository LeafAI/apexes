# 8.3 — Selected external JetStream failover campaign

Part of #240. The existing external failover receipt reviewer validates
one explicitly selected run, including its preflight, targeted stream
leader, surviving quorum cursor and post-restart replay. One successful
recorded run need not exercise the other named brokers or their
possible surviving leader combinations. This campaign reviewer adds
bounded cross-run coverage diagnostics without starting a cluster.

## Selection and trust boundary

Select two to six separately retained complete run closures from the
same recorded named broker address topology. Use an explicit private
directory with the following fixed layout:

```text
evidence/
  campaign.json
  batch-01/
    run-01/
      manifest.json
      qualification-preflight.json
      qualification-evidence.json
    run-02/
      ...
    run-03/
      ...
  batch-02/
    run-04/
      ...
    run-05/
      ...
    run-06/
      ...
```

Only directories corresponding to selected ordinals are required.
The manifest is version 1, kind selected_external_jetstream_campaign,
with a runs array. Each entry has an ordinal (one-based and consecutive)
and sha256 object containing exactly the three fixed record filenames
and their independently retained lowercase SHA-256 digests. The manifest
itself is independently digest-selected. No arbitrary file paths,
duplicate digests or repeated run identifiers are permitted.

```sh
python3 -B scripts/review_jetstream_failover_campaign.py \
    --root evidence --sha256 "$EXPECTED_CAMPAIGN_SHA256"
```

The manifest is at most 8 KiB, and each of the 18 possible selected
record files is at most 16 KiB. Fixed batch directories keep the existing
descriptor tree limits intact. All selected run leaves are pinned before
the first run record is decoded, and their identities and exact content
are rechecked on successful completion. Unselected files are not
discovered. No credentials are opened or network connections made.

## Recorded coverage and accounting

Each run is independently validated with the existing external receipt
contract, including exact preflight account counts, broker identity
transition, expected cursor bounds, replay sequence and failover flags.
A bad run cannot be masked by other successful recorded runs.
A changed node-to-address mapping is refused; this is a comparison of
one selected named topology, not a fleet-wide aggregate.

For each named node, report how often it was the restart target and
whether it also held the recorded consumer leader before the outage.
Separately count stream and consumer leaders at each of the three
recorded phases. Reconcile target-to-survivor matrices against those
phase totals and report each unobserved permissible ordered pair.
The targeted node cannot be a surviving leader. Complete named target
coverage is distinct from coverage of all six possible target-survivor
pairs. Also report co-located stream/consumer leaders and counts of
recorded leader changes or returns to the original leader.

The report counts distinct recorded server IDs and preflight ID reuse
on the same or another named node, as well as replacement IDs already
seen in earlier selected runs. A preflight ID may contribute to both
reuse categories. These are comparisons in manifest selection order,
not authenticated execution chronology or proof of continuity. A
recorded ID is not a physical host identity. Raw addresses, run IDs and
server IDs are not emitted; treat the digest-bound report as private
evidence nevertheless.

## Verification and limitations

Ordinary CI runs deterministic regression tests for full and incomplete
coverage, distinct consumer leaders, identity reuse, repeated run IDs,
changed topology, invalid receipt contracts, descriptor replacement
and bounded selection. All real multi-machine operations require
separate authorized operator execution and independent evidence.

The reviewer does not establish physical host independence, continuous
cluster history, actual election latency, power-loss durability,
production qualification, or deployment authorization. No existing
qualifying rule is relaxed. Issue #240 remains in progress.
