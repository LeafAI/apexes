# 10.2 — Synthetic end-to-end monitoring chain

Refs #244. The existing separate Prometheus delivery and Alertmanager
routing drills remain unchanged in purpose. This slice combines both
actual pinned executables with a synthetic engine exporter and a loopback
webhook. It covers the missing transport between the real components
without contacting any real engine, gateway, account, or external pager.

## Run

Use trusted local binaries of Prometheus 3.16.0 and Alertmanager 0.35.1:

```sh
python3 -B -m unittest discover -s scripts -p test_qualify_monitoring_chain.py -v
python3 -B scripts/qualify_monitoring_chain.py \
  --prometheus /path/to/prometheus --alertmanager /path/to/alertmanager
```

Hosted monitoring CI reuses the exact digest-pinned binaries acquired by
the existing drills. The chain generates disposable configurations in
a private temporary directory. The repository alert rules are copied
byte-for-byte, and the only endpoints are distinct loopback listeners.
The fixture token is not a real credential; it is stored with mode 0600.
Both children use restricted environments and isolated storage directories.
The existing child process helpers terminate and reap them on exit.

## Selected transitions

The drill checks authenticated healthy scrapes and then deliberately
rejects a scrape. It observes the selected target's up=0 and subsequently
up=1 plus a fresh accepted scrape. It does not shorten the one-minute
EngineDown rule to trigger an alert during this short interruption.

It then creates two sequential synthetic incidents, first setting
the kill-switch metric to one, then (after resolution) raising the
market-data idle metric above the repository threshold. Prometheus
evaluates the real repository rules. The actual Alertmanager routes
their notifications to the synthetic page receiver. The webhook checks
fixed labels, receiver, group identity, bounded bodies and valid
lifecycle timestamps. For each incident the selected firing must start
after the test raises its metric and its resolved notification must
match that start and a resolution after clearing. Both children must
remain running. No direct submission of synthetic alerts to Alertmanager
is used in this drill.

A successful JSON receipt binds the exact rule bytes, generated
Prometheus and Alertmanager configuration bytes, executable version
labels, instance, observed scrape counts and selected lifecycle
timestamps. It records the count of webhook batches, not all webhook
contents. Any failure emits no receipt. Configuration hashes vary with
the ephemeral paths and ports. The receipt is a local observation, not
a signed independent attestation. It does not prove every notification
was delivered, nor assert an alert delivery SLA.

## Limitations

The route configuration is a synthetic policy shared with the routing
drill, not the production paging policy. The exercise assumes trusted
local processes and executables. It is not a sandbox. It does not claim
production Compose deployment, Grafana availability, real engine or
gateway telemetry, operator acknowledgment, external delivery, HA,
or deployment authorization. A short failed scrape is not a sustained
outage qualification. Those production and degraded-service gaps
remain open.
