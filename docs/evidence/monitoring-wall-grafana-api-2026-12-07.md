# Grafana provisioning API evidence — 2026-12-07

This machine-readable receipt was produced by running
`scripts/qualify_monitoring_grafana.py` against an isolated Grafana 13.3.2
instance using the same image digest and Compose provisioning files used by
the monitoring stack. The Compose project starts only Prometheus and Grafana;
no Apexes engine, market-data gateway, database, OMS, EMS or trading process is
started by this check. The credential is a disposable CI-only password and is
not retained in the receipt.

The live API check found the five expected provisioned dashboards with 40
panels and 52 query targets. For every panel it compared the live Grafana API
response to the checked-in source for panel identity/title/type, exact query
expression and reference ID, Prometheus datasource identity and exact grid
coordinates. It also verified non-overlapping 24-column layout, the 15-second
wall refresh cadence, the 30-minute wall time range, the read-only wall and
snapshot-work dashboards, the read-only default Prometheus datasource, and
that the unauthenticated dashboard API did not return a successful response.

The separate legacy `apexes-engine` overview dashboard reports `editable=true`
in its checked-in source and in the live API; this is preserved and disclosed
rather than misrepresented as read-only. Its datasource is still read-only.
The four monitoring wall/diagnostic dashboards are read-only.

The receipt pins the Grafana image digest, hashes all dashboard JSON and both
Grafana provisioning YAML files, and explicitly states `synthetic_only=true`
and `production_qualified=false`. It does not verify rendered pixels, display
legibility, physical kiosk behaviour, real exchange feeds, sustained
production load, alert delivery or remote-access signoff. Human multi-screen
review and real-feed operational qualification remain outstanding; issue #271
remains In Progress.
