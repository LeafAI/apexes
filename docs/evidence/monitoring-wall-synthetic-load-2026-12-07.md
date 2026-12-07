# Synthetic monitoring-wall runtime evidence — 2026-12-07

This receipt is the exact machine-readable output of the Prometheus 3.16.0
runtime dashboard qualification on 2026-12-07. The Prometheus executable was
extracted from `prom/prometheus:v3.16.0@sha256:e04987641b57704f408e31f6373ba4138ecf27cb4a165d24aabb6c38fddd0f06` and run with the pinned `python:3.13-slim@sha256:168d3a5d10f2152f8e8d77b6843ac82c22a846cfefeef7afdf9aa630404e82a7` image on Linux arm64 inside the runner's Colima VM.

The receipt records 32 dashboard expressions, 128 authenticated synthetic
scrapes across four loopback fixtures, 54,269 instant-vector queries in five
seconds, zero query errors, and five fresh scrapes per target during the
concurrent query phase. It binds dashboard and rule SHA-256 digests and records
all measured latency/throughput values.

This is synthetic, isolated test evidence only. The receipt intentionally
states `synthetic_only=true` and `production_qualified=false`. It does not
qualify Grafana rendering, physical displays, real exchange feeds, production
capacity, alert routing, remote access or deployment thresholds.
