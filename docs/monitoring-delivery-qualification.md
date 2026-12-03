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

## Real Alertmanager routing drill (#244)

The separate `scripts/qualify_alertmanager_routing.py` drill runs a trusted
Alertmanager 0.35.1 executable with an ephemeral JSON/YAML configuration,
loopback HTTP listeners, private temporary storage and clustering disabled.
It submits synthetic v2 alerts directly, rather than changing the existing
Prometheus scrape/notification drill. It does not load deployment
configuration, credentials, trading processes or external notification URLs.

The test policy groups by job and instance, routes page and warning
severity to distinct webhook paths, and inhibits warnings only while the
same job/instance has a firing kill-switch alert. This is an illustrative
test policy, not a recommendation to suppress real trading warnings.

The drill verifies:

- The two page alerts are delivered together in one firing notification.
- A warning for the same instance is suppressed after the source alert
  is established; a different instance's warning is delivered.
- Both page alerts produce resolved notifications with the original start
  times and the selected resolution boundary.
- The formerly inhibited warning is subsequently delivered, and both
  warnings produce resolved notifications.
- Receiver names, group labels, timestamps, bounded webhook sizes and
  fixed alert identities are checked; malformed or unexpected notifications
  fail the drill rather than count as successful delivery.

Run locally with a trusted pinned binary:

```sh
python3 -B -m unittest discover -s scripts -p test_qualify_alertmanager_routing.py -v
python3 -B scripts/qualify_alertmanager_routing.py --alertmanager /path/to/alertmanager
```

Hosted monitoring CI downloads the upstream Linux amd64 0.35.1 release
archive, checks its pinned SHA-256 before extracting the selected
executable, and performs the drill. A receipt includes the exact
generated configuration hash, observed notification count and the
qualification flags. The hash varies with the ephemeral webhook port.
No external delivery, live end-to-end Prometheus-to-pager integration,
production inhibition policy, operator acknowledgement, HA or deployment
authorization is claimed. The local host and executable are trusted;
loopback is not a sandbox against other local processes.
