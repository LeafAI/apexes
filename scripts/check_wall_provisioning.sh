#!/usr/bin/env bash
# Disposable Grafana fixture only; never use deployment secrets or existing volumes.
set -euo pipefail
cd "$(dirname "$0")/.."
root="$PWD"
tmp=$(mktemp -d)
container=""
network=""
cleanup() {
    if [[ -n "$container" ]]; then docker rm -fv "$container" >/dev/null 2>&1 || true; fi
    if [[ -n "$network" ]]; then docker network rm "$network" >/dev/null 2>&1 || true; fi
    rm -rf "$tmp"
}
trap cleanup EXIT
# The pinned image matches the production monitoring overlay. Do not use
# Compose up: this test must never launch another deployment service.
image=grafana/grafana:13.3.2@sha256:81556409ba48b2b922e0adb69a2511337d8ba7578f11962eefa6149a2d815101
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_qualify_wall_provisioning.py -v
python3 -B scripts/prepare_monitoring_dashboard.py "$tmp/apexes-engine.json"
chmod 0444 "$tmp/apexes-engine.json"
# Dedicated bridge: no other workload is joined; no actual Prometheus service
# is started or queried. Only the fixture API is published to host loopback.
network=$(docker network create "apexes-wall-ci-$(basename "$tmp")")
container=$(docker run --detach --network "$network" --publish 127.0.0.1::3000 \
    --env GF_SECURITY_ADMIN_USER=admin \
    --env GF_SECURITY_ADMIN_PASSWORD=ci-only-wall-fixture-not-a-deployment-secret \
    --env GF_AUTH_ANONYMOUS_ENABLED=false \
    --env GF_USERS_ALLOW_SIGN_UP=false \
    --env GF_ANALYTICS_REPORTING_ENABLED=false \
    --env GF_ANALYTICS_CHECK_FOR_UPDATES=false \
    --env GF_ANALYTICS_CHECK_FOR_PLUGIN_UPDATES=false \
    --env GF_PLUGINS_PREINSTALL_DISABLED=true \
    --mount "type=bind,src=$root/deploy/monitoring/grafana/provisioning,dst=/etc/grafana/provisioning,readonly" \
    --mount "type=bind,src=$tmp/apexes-engine.json,dst=/var/lib/apexes/dashboards/apexes-engine.json,readonly" \
    --mount "type=bind,src=$root/deploy/monitoring/wall/execution.json,dst=/var/lib/apexes/dashboards/wall-execution.json,readonly" \
    --mount "type=bind,src=$root/deploy/monitoring/wall/gateway.json,dst=/var/lib/apexes/dashboards/wall-gateway.json,readonly" \
    --mount "type=bind,src=$root/deploy/monitoring/wall/risk.json,dst=/var/lib/apexes/dashboards/wall-risk.json,readonly" \
    --mount "type=bind,src=$root/deploy/monitoring/wall/snapshot-work.json,dst=/var/lib/apexes/dashboards/snapshot-work.json,readonly" \
    "$image")
endpoint=$(docker port "$container" 3000/tcp)
python3 -B scripts/qualify_wall_provisioning.py --endpoint "$endpoint" --engine-dashboard "$tmp/apexes-engine.json"
