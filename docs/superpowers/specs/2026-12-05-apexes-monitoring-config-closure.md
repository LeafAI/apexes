# 10.2 — Selected synthetic monitoring configuration closure

Part of #244. Previously the synthetic Prometheus/Alertmanager chain
and sustained-outage receipts contained configuration digests, but
their ephemeral configuration files were discarded. This change
retains exact configuration bytes on request and independently
reconstructs the recorded isolated topology.

## Collection

Use the existing isolated drill with its pinned binary versions.
Select a fresh directory under a trusted private parent:

```sh
umask 077
python3 -B scripts/qualify_monitoring_chain.py \
    --prometheus /path/to/prometheus --alertmanager /path/to/alertmanager \
    --evidence-dir /private/new-chain > /private/chain-receipt.json
```

The sustained-outage drill accepts the same optional flag. Its
required hold durations and lifecycle checks remain unchanged.
Without the flag the original output contract is unchanged. With it,
a successful drill retains four files:

- receipt.json — exact stdout receipt bytes including final LF;
- alerts.yml — exact rule bytes passed to the synthetic drill;
- prometheus.json — exact generated scrape/alert configuration;
- alertmanager.json — exact generated routing configuration.

The synthetic credential file contents are deliberately excluded.
Only its temporary path occurs in the generated configuration.
No production configuration, token, or external endpoint is required.
Use an ordinary absolute temporary path with ASCII path components.
Publication is exclusive; a failed collection or write may leave
incomplete files. Never reuse a target directory, and retain the
successful process status and receipt digest separately.

## Offline verification

```sh
python3 -B scripts/review_monitoring_config_closure.py \
    --root /private/new-chain --role chain --sha256 "$SELECTED_RECEIPT_SHA256"
```

Use role outages for the sustained-outage receipt. All four selected
regular files remain descriptor-pinned through the final digest
checks. The selected receipt binds the three subordinate digests.
The existing exact drill receipt parser remains authoritative.
Malformed JSON, duplicate keys, changed bytes, noncanonical config
encoding and incorrect synthetic topology are refused.

The review rebuilds both complete JSON configurations from the
recorded loopback exporter, manager and sink endpoints and the
synthetic rule and sibling credential paths. It requires three
distinct canonical loopback addresses, exact scrape and evaluation
timings, authentication type, static targets, receiver definitions,
grouping, inhibition, and resolved delivery settings. Extra fields
are refused rather than ignored. Paths in configurations are never
dereferenced; no credentials are read and no endpoints contacted.

CI checks producer/reviewer compatibility in the actual isolated
synthetic chain and outage exercises. The retained stdout and rule
bytes must match the existing three-drill review selection. Regression
tests cover modified fields, endpoint collisions, malformed encoding,
private publication, digest mismatch, descriptor replacement and
producer integration using mocked process boundaries.

These checks establish the recorded configuration contract, not
runtime configuration attestation or rule semantics independent of
the producer. Raw scrape/notification provenance, independent
execution, production delivery and external paging remain
unqualified. No deployment authorization is given. Issue #244
remains in progress.
