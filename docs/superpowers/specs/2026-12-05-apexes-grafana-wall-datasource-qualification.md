# 10.2 — Synthetic Grafana-to-Prometheus wall datasource qualification

## Scope

The earlier Grafana provisioning qualification verifies dashboard models,
query definitions, datasource configuration and anonymous access refusal.
It deliberately does not send queries to a running Prometheus. This
increment exercises the provisioned read-only datasource proxy with a
disposable Prometheus instance and the actual wall recording rules.

The fixture is not a production scrape, a real market feed or evidence
of trading safety. It uses synthetic recording rules only, no configured
scrape targets, no alert destinations, no production credentials, no
existing volumes and no Apexes service. Both images are pinned to the
same digests as the monitoring overlay. Only the Grafana API is
published on a host loopback port; Prometheus is addressed by its
isolated fixture network alias.

## Selected behavior

All seven target expressions are read from the provisioned dashboards and
matched against the repository models. They are evaluated through the
same provisioned datasource UID at one explicit UTC evaluation instant.

| Panel / target | Required synthetic observation |
| --- | --- |
| Execution 1/A | Per-engine feed state: healthy 2, degraded 1, down and missing 0. |
| Gateway 1/A | Per-gateway feed state: healthy 2, inactive stream 1, down and missing 0. |
| Risk 1/A | Kill switch 0 and 1 for fresh engines; absent for down/missing engines. |
| Risk 2/A | Connected 1 and disconnected 0 for the selected market family; absent for down/missing. |
| Risk 3/A | Unflattened position counts 0 and 2; absent for down/missing. |
| Gateway 6/A | Book cache occupancy 20% and 100%; no down/missing series. |
| Gateway 6/B | Level occupancy 10%; inconsistent over-capacity, down and missing inputs are absent. |

The validator compares exact job, instance, family, metric identity,
numeric values and sample timestamps. Duplicate, partial, unexpected,
nonfinite or incorrectly labelled data is refused. Missing evidence is
not substituted with zero. The query proxy must refuse anonymous
requests before authenticated evidence is considered. Startup delays
allow bounded retries of the *entire* same-instant selection, not a
collection of favorable samples from different attempts.

## Reproduction

On a Docker-capable test host, from the repository root:

```bash
mkdir -p qualification-evidence
bash scripts/check_wall_provisioning.sh \
  --datasource-receipt qualification-evidence/grafana-wall-datasource.json \
  > qualification-evidence/grafana-wall-provisioning.json
```

The original no-argument provisioning qualification remains available.
The CI workflow retains both receipts, with a separate datasource
receipt identifying source-dashboard, expression, fixture and rule
digests and exact synthetic observations. The receipt is a summary, not
a signed raw network transcript. Its timestamps are evaluation timestamps,
not proof of production freshness or clock synchronization.

Offline tests:

```bash
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_qualify_wall_datasource.py -v
```

The fixture rules may also be checked and evaluated directly with the
pinned Prometheus binary. Direct evaluation verifies the fixture and
PromQL behavior, not Grafana transport. Full qualification requires the
actual isolated Grafana-to-Prometheus path in Docker CI.

## Explicit limitations

The selected instant queries do not prove browser rendering, range
query rendering, real engine/gateway connectivity, actual deployment
authorization, production access or external paging. The fixture tests
static representative states rather than a real dynamic outage or
account recovery. The project item remains in progress until its
remaining operational acceptance criteria are independently qualified.
