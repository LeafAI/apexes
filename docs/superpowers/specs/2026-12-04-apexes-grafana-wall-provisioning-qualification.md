# 9.6 — Isolated Grafana wall provisioning qualification

Refs #271. This slice verifies the actual pinned Grafana server's
provisioning API rather than only checking source JSON and PromQL
fixtures. No production dashboard, configuration or launch default
changes. It does not start a trading process or a real data source.

## Run

```sh
python3 -B -W error::ResourceWarning -m unittest discover -s scripts \
  -p test_qualify_wall_provisioning.py -v
bash scripts/check_wall_provisioning.sh
```

The shell wrapper requires a trusted Docker host and the pinned Grafana
13.3.2 image from the monitoring overlay. It creates a disposable bridge,
a fresh container with no existing persistent volume, and an ephemeral
host port bound to IPv4 loopback. Only the repository provisioning
files and four selected dashboard models are mounted read-only. The
engine importable dashboard is prepared using the existing helper.
The fixed password is exclusively a synthetic fixture credential;
never use it in a real deployment. The wrapper disables anonymous
access, sign-up, analytics and update checks. Container, anonymous
volumes, network and temporary dashboard are cleaned up on exit.

## API contract

The checker accepts only an explicit IPv4 loopback endpoint, uses
bounded GET requests, never follows redirects, and waits at most
60 seconds for the selected health and dashboard search responses
(subject to the bounded last request). It checks:

- exact Grafana version and healthy database;
- exactly four dashboard identities (original engine and three walls);
- refusal of unauthenticated search, datasource and all four dashboard
  API routes;
- fixed Prometheus datasource UID, URL, type, access, default and
  read-only configuration, without datasource credentials;
- provisioned dashboard identity, selected editable/refresh/time
  fields, complete panel IDs, geometry, type, descriptions, datasource,
  query expressions and selected presentation settings, including
  unknown-state mappings and null handling.

Additive migration fields and panel order changes are tolerated, but
altered selected values or extra panels/targets are not. The original
engine model retains its own editable flag; the three wall models
remain noneditable. The API's reported canSave capability is recorded,
not equated with the file-provider's allowUiUpdates setting or proof
that a save attempt was rejected. The checker performs no writes.

The positive receipt records source hashes, selected model identities,
panel counts, provisioning metadata and anonymous refusal count. It
does not include fixture authorization headers or arbitrary API bodies.
Failed runs produce no positive receipt. CI retains the successful
synthetic receipt for 30 days.

## Boundaries

This is server-side provisioning and API access qualification, not
a browser rendering test, physical multi-display kiosk review,
dashboard write-refusal test, live datasource query, production access
review or actual feed latency qualification. The network is a disposable
Docker bridge, not a security sandbox. The operator must use an isolated
trusted Docker host. Local deterministic tests do not require Docker;
the actual Grafana run requires hosted CI or a Docker-capable host.
Issue #271 remains in progress.
