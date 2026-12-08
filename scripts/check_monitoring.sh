#!/usr/bin/env bash
# Offline CI: validate configuration and synthetic alerts; start no Apexes trading services.
set -euo pipefail
cd "$(dirname "$0")/.."
root="$PWD"
# Keep bind-mounted test secrets under the repository: macOS/Colima cannot
# necessarily share the private /var/folders temp root with Docker Desktop.
mkdir -p "$root/target"
tmp="$(mktemp -d "$root/target/apexes-monitoring-ci.XXXXXX")"
chmod 0700 "$tmp"
container=""
grafana_project="apexes-wall-ci-${GITHUB_RUN_ID:-local}-$$"
grafana_started=0
cleanup() {
    local status=$?
    if [[ "$status" -ne 0 && "$grafana_started" == 1 ]]; then
        docker compose -p "$grafana_project" \
            -f docker-compose.yml -f docker-compose.monitoring.yml \
            -f docker-compose.gateway-metrics.yml --profile monitoring \
            logs --tail=80 prometheus grafana >&2 || true
    fi
    if [[ "$grafana_started" == 1 ]]; then
        docker compose -p "$grafana_project" \
            -f docker-compose.yml -f docker-compose.monitoring.yml \
            -f docker-compose.gateway-metrics.yml --profile monitoring \
            down -v --remove-orphans >/dev/null 2>&1 || true
    fi
    if [[ -n "$container" ]]; then
        docker rm "$container" >/dev/null 2>&1 || true
    fi
    rm -rf "$tmp"
    return "$status"
}
trap cleanup EXIT
# Test values only; never use these as actual deployment credentials.
printf 'ci-only-metrics-token\n' > "$tmp/token"
printf 'ci-only-admin-password\n' > "$tmp/password"
chmod 0444 "$tmp/token" "$tmp/password"
python3 scripts/test_monitoring_wall.py
python3 -B -m unittest discover -s scripts -p test_monitoring_wall_display_checklist.py -v
python3 -B -m unittest discover -s scripts -p test_verify_monitoring_wall_display_qualification.py -v
python3 -B -m unittest discover -s scripts -p test_prepare_monitoring_dashboard.py -v
python3 scripts/prepare_monitoring_dashboard.py "$tmp/apexes-engine.json"
python3 - "$tmp/apexes-engine.json" <<'PY'
import json
import pathlib
import sys

source = json.loads(pathlib.Path("deploy/grafana/apexes-engine.json").read_text())
target = json.loads(pathlib.Path(sys.argv[1]).read_text())
assert target["uid"] == source["uid"]
assert len(target["panels"]) == len(source["panels"])
assert "__inputs" not in target
assert "${DS_PROMETHEUS}" not in json.dumps(target)
for panel in target["panels"]:
    if panel.get("datasource", {}).get("type") == "prometheus":
        assert panel["datasource"]["uid"] == "apexes-prometheus"
PY
if python3 scripts/prepare_monitoring_dashboard.py "$tmp/apexes-engine.json" 2>/dev/null; then
    echo "dashboard generation unexpectedly overwrote existing file" >&2
    exit 1
fi
export APEXES_NETWORK=testnet
export APEXES_MONITORING_TOKEN_FILE="$tmp/token"
export APEXES_GRAFANA_PASSWORD_FILE="$tmp/password"
export APEXES_MONITORING_DASHBOARD_FILE="$tmp/apexes-engine.json"
export APEXES_GATEWAY_METRICS_TOKEN_FILE="$tmp/token"
docker compose -f docker-compose.yml -f docker-compose.monitoring.yml --profile monitoring config --quiet
docker compose -f docker-compose.yml -f docker-compose.monitoring.yml -f docker-compose.gateway-metrics.yml --profile monitoring config --quiet
image=prom/prometheus:v3.16.0@sha256:e04987641b57704f408e31f6373ba4138ecf27cb4a165d24aabb6c38fddd0f06
docker run --rm --network none --entrypoint /bin/promtool \
    -v "$root/deploy/monitoring/prometheus/prometheus.yml:/etc/prometheus/apexes.yml:ro" \
    -v "$root/deploy/monitoring/wall/rules.yml:/etc/prometheus/wall-rules.yml:ro" \
    -v "$root/deploy/prometheus/alerts.yml:/etc/prometheus/alerts.yml:ro" \
    -v "$tmp/token:/run/secrets/engine_metrics_token:ro" \
    "$image" check config /etc/prometheus/apexes.yml
docker run --rm --network none --entrypoint /bin/promtool \
    -v "$root/deploy/monitoring/prometheus/prometheus.yml:/etc/prometheus/apexes.yml:ro" \
    -v "$root/deploy/monitoring/wall/rules.yml:/etc/prometheus/wall-rules.yml:ro" \
    -v "$root/deploy/prometheus/alerts.yml:/etc/prometheus/alerts.yml:ro" \
    -v "$root/deploy/monitoring/prometheus/scrape.d/gateway.yml:/etc/prometheus/scrape.d/gateway.yml:ro" \
    -v "$tmp/token:/run/secrets/engine_metrics_token:ro" \
    -v "$tmp/token:/run/secrets/gateway_metrics_token:ro" \
    "$image" check config /etc/prometheus/apexes.yml
docker run --rm --network none --entrypoint /bin/promtool \
    -v "$root:/repo:ro" "$image" test rules /repo/deploy/monitoring/prometheus/alerts.test.yml
docker run --rm --network none --entrypoint /bin/promtool \
    -v "$root:/repo:ro" "$image" test rules /repo/deploy/monitoring/prometheus/session-ledger.test.yml
docker run --rm --network none --entrypoint /bin/promtool \
    -v "$root:/repo:ro" "$image" test rules /repo/deploy/monitoring/wall/rules.test.yml

# Start only the pinned monitoring components. No Apexes engine, gateway,
# Postgres, ClickHouse or trading process is started by this qualification.
# The live Grafana API check validates provisioned dashboard configuration,
# read-only wall access, datasource identity, exact query targets and layout.
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_qualify_monitoring_grafana.py -v
grafana_started=1
docker compose -p "$grafana_project" \
    -f docker-compose.yml -f docker-compose.monitoring.yml \
    -f docker-compose.gateway-metrics.yml --profile monitoring \
    up -d prometheus grafana
python3 -B scripts/qualify_monitoring_grafana.py \
    --url http://127.0.0.1:3000 --password-file "$tmp/password" \
    | tee "$tmp/grafana-wall.json"

# Run the exact image's Prometheus executable on the CI host against an
# ephemeral loopback fixture. The extraction container is never started.
python3 -B -m unittest discover -s scripts -p test_qualify_monitoring_delivery.py -v
container=$(docker create --network none "$image")
docker cp "$container:/bin/prometheus" "$tmp/prometheus"
docker rm "$container" >/dev/null
container=""
chmod 0700 "$tmp/prometheus"
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_qualify_monitoring_dashboards.py -v
python3 -B scripts/qualify_monitoring_dashboards.py --prometheus "$tmp/prometheus" | tee "$tmp/dashboards.json"
mkdir "$tmp/chain-evidence"
cp deploy/prometheus/alerts.yml "$tmp/chain-evidence/alerts.yml"
python3 -B scripts/qualify_monitoring_delivery.py --prometheus "$tmp/prometheus" | tee "$tmp/chain-evidence/delivery.json"

# Real Alertmanager, isolated from external notification systems. Pin the
# upstream Linux amd64 release archive by content, not merely the tag.
python3 -B -m unittest discover -s scripts -p test_qualify_alertmanager_routing.py -v
alertmanager_version=0.35.1
alertmanager_archive="$tmp/alertmanager.tar.gz"
curl --fail --silent --show-error --location --max-time 120 \
    "https://github.com/prometheus/alertmanager/releases/download/v${alertmanager_version}/alertmanager-${alertmanager_version}.linux-amd64.tar.gz" \
    -o "$alertmanager_archive"
python3 - "$alertmanager_archive" <<'PY'
import hashlib
import sys

with open(sys.argv[1], "rb") as archive:
    actual = hashlib.file_digest(archive, "sha256").hexdigest()
if actual != "626bb9ae4486e14044705a6d6a0394f2ad8e3bf40df918f18f15b3d3775aa069":
    raise SystemExit("Alertmanager archive digest mismatch")
PY
tar -xzf "$alertmanager_archive" -C "$tmp" --strip-components=1 \
    "alertmanager-${alertmanager_version}.linux-amd64/alertmanager"
chmod 0700 "$tmp/alertmanager"
python3 -B scripts/qualify_alertmanager_routing.py --alertmanager "$tmp/alertmanager" | tee "$tmp/routing.json"
python3 -B -m unittest discover -s scripts -p test_qualify_monitoring_chain.py -v
python3 -B scripts/qualify_monitoring_chain.py --prometheus "$tmp/prometheus" --alertmanager "$tmp/alertmanager" --evidence-dir "$tmp/chain-config-closure" | tee "$tmp/chain-evidence/chain.json"

# Preserve the real one-minute hold durations; do not rewrite alert rules.
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_qualify_monitoring_outages.py -v
python3 -B scripts/qualify_monitoring_outages.py --prometheus "$tmp/prometheus" --alertmanager "$tmp/alertmanager" --evidence-dir "$tmp/outages-config-closure" | tee "$tmp/chain-evidence/outages.json"

# Bind the three successful drill outputs to the same retained rule bytes.
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_review_monitoring_chain_receipts.py -v
python3 -B scripts/review_monitoring_chain_receipts.py --root "$tmp/chain-evidence" \
    --rules-sha256 "$(sha256sum "$tmp/chain-evidence/alerts.yml" | cut -d ' ' -f 1)" \
    --delivery-sha256 "$(sha256sum "$tmp/chain-evidence/delivery.json" | cut -d ' ' -f 1)" \
    --chain-sha256 "$(sha256sum "$tmp/chain-evidence/chain.json" | cut -d ' ' -f 1)" \
    --outages-sha256 "$(sha256sum "$tmp/chain-evidence/outages.json" | cut -d ' ' -f 1)"

# Independently reconstruct the isolated topology from the exact retained config bytes.
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_review_monitoring_config_closure.py -v
for role in chain outages; do
    cmp "$tmp/chain-evidence/$role.json" "$tmp/$role-config-closure/receipt.json"
    cmp "$tmp/chain-evidence/alerts.yml" "$tmp/$role-config-closure/alerts.yml"
    python3 -B scripts/review_monitoring_config_closure.py --root "$tmp/$role-config-closure" \
        --role "$role" --sha256 "$(sha256sum "$tmp/chain-evidence/$role.json" | cut -d ' ' -f 1)"
done

# Deliberate synthetic webhook 503 responses must not count as delivery.
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_qualify_alertmanager_retry.py -v
python3 -B scripts/qualify_alertmanager_retry.py --alertmanager "$tmp/alertmanager" | tee "$tmp/retry.json"

# An exact synthetic operator silence must not suppress unrelated alerts.
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_qualify_alertmanager_silence.py -v
python3 -B scripts/qualify_alertmanager_silence.py --alertmanager "$tmp/alertmanager" | tee "$tmp/silence.json"

# Review the three exact outputs together. The CI-generated selections test
# producer/reviewer compatibility; operators select trusted digests separately.
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_review_alertmanager_receipts.py -v
python3 -B scripts/review_alertmanager_receipts.py --root "$tmp" \
    --routing-sha256 "$(sha256sum "$tmp/routing.json" | cut -d ' ' -f 1)" \
    --retry-sha256 "$(sha256sum "$tmp/retry.json" | cut -d ' ' -f 1)" \
    --silence-sha256 "$(sha256sum "$tmp/silence.json" | cut -d ' ' -f 1)"
