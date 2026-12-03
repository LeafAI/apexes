# Synthetic Prometheus notification delivery (#585)

The offline monitoring checks now include a disposable Prometheus 3.16.0
process with the repository's exact alert rules, a synthetic loopback
metrics exporter, and a loopback HTTP fixture implementing the Alertmanager
v2 alert submission endpoint. The configuration is generated in a private
temporary directory and includes only the selected local addresses, a fake
viewer credential, and the repository rule bytes. No engine, gateway,
exchange account, real Alertmanager or external pager is started.

The qualification verifies the following in sequence:

1. The authenticated exporter is scraped successfully while its synthetic
   kill-switch metric is zero.
2. A deliberate HTTP 401 response causes the selected scrape's `up` to be
   zero; restoring the exporter produces a new authenticated scrape.
3. Engaging the synthetic kill-switch yields the actual repository
   `ApexesKillSwitchEngaged` firing notification, with the expected
   `job`, `instance`, `severity=page` and alert name.
4. Clearing the metric yields a resolved notification for the same alert
   start timestamp, after the firing observation.

The test uses one-second scrape and evaluation intervals and a short resend
interval to bound execution. It does not change the production intervals,
thresholds or rule expressions. HTTP bodies, observed alert records and
process waits are bounded. The fixture refuses malformed submissions,
unexpected selected alert labels and invalid lifecycle timestamps. The
child process is terminated and reaped, and temporary data is removed.

Run against a trusted pinned binary locally:

```sh
python3 -m unittest discover -s scripts -p test_qualify_monitoring_delivery.py -v
python3 scripts/qualify_monitoring_delivery.py --prometheus /path/to/prometheus
```

In hosted CI, `check_monitoring.sh` extracts the executable from the
already digest-pinned monitoring image without starting a container, then
runs the drill. The emitted JSON records the rule-file SHA-256 and selected
synthetic assertions. This is a loopback protocol qualification, not a
real Alertmanager routing/grouping/inhibition test, delivery SLA,
production credential validation, or production network isolation guarantee.
Use a trusted local host and binary; other local processes are outside the
fixture's trust boundary. Actual external notification routing, pager
configuration, operator acknowledgement and deployment signoff remain open.
