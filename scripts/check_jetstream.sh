#!/usr/bin/env bash
# Download fixed qualification dependencies into a temporary directory;
# verify SHA-256 before extraction. No installation into the host environment.
set -euo pipefail
cd "$(dirname "$0")/.."
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
echo "Downloading pinned NATS server"
curl -fsSL --retry 3 --retry-all-errors --retry-max-time 90 --connect-timeout 10 --max-time 30 \
    https://github.com/nats-io/nats-server/releases/download/v2.15.3/nats-server-v2.15.3-linux-amd64.tar.gz \
    -o "$tmp/server.tar.gz"
printf '%s  %s\n' 32e18c1e78d7ef4f86e483070eef3abb2647c3d4d67e29668077c7ad81da0797 "$tmp/server.tar.gz" | sha256sum -c -
tar -xzf "$tmp/server.tar.gz" --strip-components=1 -C "$tmp" nats-server-v2.15.3-linux-amd64/nats-server
echo "Downloading pinned Python NATS client"
curl -fsSL --retry 3 --retry-all-errors --retry-max-time 90 --connect-timeout 10 --max-time 30 \
    https://files.pythonhosted.org/packages/b4/5a/dbc821dce27cf8f322f36fc99ad2b5c61d37f0b6a96604077aae892ccffb/nats_py-2.17.0-py3-none-any.whl \
    -o "$tmp/client.whl"
printf '%s  %s\n' fc7d01f68957462220d6bdce310cad1707eeb5fbd369903d84217b18ea341c0e "$tmp/client.whl" | sha256sum -c -
python3 -m zipfile -e "$tmp/client.whl" "$tmp/site"
PYTHONPATH="$tmp/site" python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_jetstream_example_contract.py
PYTHONPATH="$tmp/site" python3 -B -m unittest discover -s scripts -p test_jetstream_replay_readiness.py
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_review_jetstream_drills.py
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_review_jetstream_inbox_audit.py
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_jetstream_inbox_audit_bundle.py
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_compare_jetstream_inbox_quiescent.py
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_compare_jetstream_inbox_pending_tail.py
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_review_jetstream_baseline.py
PYTHONPATH="$tmp/site" python3 -B -m unittest discover -s scripts -p test_qualify_jetstream_remote.py
PYTHONPATH="$tmp/site" python3 -B -m unittest discover -s scripts -p test_jetstream_external_bundle.py
PYTHONPATH="$tmp/site" python3 -B -m unittest discover -s scripts -p test_jetstream_external_publication.py
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_review_jetstream_external.py
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_review_jetstream_failover_campaign.py
PYTHONPATH="$tmp/site" python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_jetstream_external_observer.py
PYTHONPATH="$tmp/site" python3 scripts/qualify_jetstream.py --nats-server "$tmp/nats-server" | tee "$tmp/baseline.json"
PYTHONPATH="$tmp/site" python3 scripts/qualify_jetstream_replicas.py --nats-server "$tmp/nats-server" | tee "$tmp/replicas.json"
PYTHONPATH="$tmp/site" python3 scripts/qualify_jetstream_scopes.py --nats-server "$tmp/nats-server" | tee "$tmp/scopes.json"
PYTHONPATH="$tmp/site" python3 scripts/qualify_jetstream_acl.py --nats-server "$tmp/nats-server" | tee "$tmp/acl.json"
# Verify the exact four synthetic outputs against the selected examples.
selected_digest() {
    sha256sum "$1" | cut -d ' ' -f 1
}
python3 -B scripts/review_jetstream_baseline.py --example-root deploy/jetstream \
    --baseline "$tmp/baseline.json" "$(selected_digest "$tmp/baseline.json")" \
    --replicas "$tmp/replicas.json" "$(selected_digest "$tmp/replicas.json")" \
    --scopes "$tmp/scopes.json" "$(selected_digest "$tmp/scopes.json")" \
    --acl "$tmp/acl.json" "$(selected_digest "$tmp/acl.json")"
# Separate abrupt termination drill: the selected 500ms quiescence is
# deliberately not a broker fsync or immediate-crash durability guarantee.
PYTHONPATH="$tmp/site" python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_jetstream_crash.py
mkdir "$tmp/crash-evidence"
PYTHONPATH="$tmp/site" python3 -B scripts/qualify_jetstream_crash.py --nats-server "$tmp/nats-server" | tee "$tmp/crash-evidence/crash.json"
PYTHONPATH="$tmp/site" python3 -B scripts/review_jetstream_crash.py --root "$tmp/crash-evidence" --sha256 "$(selected_digest "$tmp/crash-evidence/crash.json")"
# Complete same-host three-replica process outage; the retained state must
# recover without provisioning replacement streams or consumers.
PYTHONPATH="$tmp/site" python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_jetstream_cluster_outage.py
PYTHONPATH="$tmp/site" python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_jetstream_outage_campaign.py
PYTHONPATH="$tmp/site" python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_jetstream_outage_post_replay.py
PYTHONPATH="$tmp/site" python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_jetstream_replay_admission.py
PYTHONPATH="$tmp/site" python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_jetstream_outage_replay_paths.py
PYTHONPATH="$tmp/site" python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_jetstream_outage_replay_cohorts.py
PYTHONPATH="$tmp/site" python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_jetstream_outage_role_projections.py
PYTHONPATH="$tmp/site" python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_jetstream_campaign_publication.py
PYTHONPATH="$tmp/site" python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_review_jetstream_recovery_suite.py
PYTHONPATH="$tmp/site" python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_review_jetstream_qualification_index.py
PYTHONPATH="$tmp/site" python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_review_jetstream_outage_index.py
PYTHONPATH="$tmp/site" python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_jetstream_outage_paths.py
PYTHONPATH="$tmp/site" python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_jetstream_outage_observations.py
PYTHONPATH="$tmp/site" python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_review_jetstream_baseline_closure.py
mkdir "$tmp/cluster-outage-evidence"
PYTHONPATH="$tmp/site" python3 -B scripts/qualify_jetstream_cluster_outage.py --nats-server "$tmp/nats-server" | tee "$tmp/cluster-outage-evidence/outage.json"
PYTHONPATH="$tmp/site" python3 -B scripts/review_jetstream_cluster_outage.py --root "$tmp/cluster-outage-evidence" --sha256 "$(selected_digest "$tmp/cluster-outage-evidence/outage.json")"
# Opt-in repeated same-host recovery qualification; the ordinary CI drill
# remains unchanged to avoid multiplying broker startup latency on every PR.
if [[ "${APEXES_JETSTREAM_OUTAGE_CAMPAIGN:-0}" == 1 ]]; then
    PYTHONPATH="$tmp/site" python3 -B scripts/qualify_jetstream_outage_campaign.py \
        --nats-server "$tmp/nats-server" --runs 2 --output "$tmp/outage-campaign"
    PYTHONPATH="$tmp/site" python3 -B scripts/review_jetstream_outage_campaign.py \
        --root "$tmp/outage-campaign" --sha256 "$(selected_digest "$tmp/outage-campaign/campaign.json")"
fi
if [[ "${1:-}" == --rust ]]; then
    command -v openssl >/dev/null
    APEXES_TEST_NATS_SERVER="$tmp/nats-server" cargo test -p apexes-message-bus --locked --test jetstream_connection -- --ignored --test-threads=1
    APEXES_TEST_NATS_SERVER="$tmp/nats-server" cargo test -p apexes-message-bus --locked --test jetstream_publisher -- --ignored --test-threads=1
    APEXES_TEST_NATS_SERVER="$tmp/nats-server" cargo test -p apexes-message-bus --locked --test jetstream_retained_reconciliation -- --ignored --test-threads=1
    APEXES_TEST_NATS_SERVER="$tmp/nats-server" cargo test -p apexes-market-data-gateway --locked --test jetstream_capture_retained -- --ignored --test-threads=1
    APEXES_TEST_NATS_SERVER="$tmp/nats-server" cargo test -p apexes-message-bus --locked --test jetstream_immediate_recovery -- --ignored --test-threads=1 --nocapture
    APEXES_TEST_NATS_SERVER="$tmp/nats-server" cargo test -p apexes-message-bus --locked --test jetstream_stream_policy -- --ignored --test-threads=1
    APEXES_TEST_NATS_SERVER="$tmp/nats-server" cargo test -p apexes-engine --locked --bin apexes-engine inbox_backtest::tests::real_broker_gateway_to_engine_recovery -- --ignored --exact --test-threads=1
    APEXES_TEST_NATS_SERVER="$tmp/nats-server" cargo test -p apexes-engine --locked --test jetstream_inbox_audit_process -- --ignored --test-threads=1
    if [[ "${2:-}" == --partition ]]; then
        # Compile unprivileged; only the resulting dedicated test executable
        # runs inside the disposable network namespace.
        cargo test -p apexes-message-bus --locked --test jetstream_remote --no-run --message-format=json > "$tmp/remote-build.json"
        remote_worker="$(python3 - "$tmp/remote-build.json" <<'PYTHON'
import json
import pathlib
import sys

with open(sys.argv[1]) as source:
    records = [json.loads(line) for line in source]
workers = {record["executable"] for record in records
           if record.get("reason") == "compiler-artifact"
           and record.get("target", {}).get("name") == "jetstream_remote"
           and record.get("executable") and record.get("profile", {}).get("test")}
assert len(workers) == 1, "expected one compiled remote integration test"
print(pathlib.Path(workers.pop()).resolve(strict=True))
PYTHON
)"
    fi
fi

# Opt-in privileged Linux qualification. The Python launcher creates a
# fresh outer network namespace before configuring any interfaces or rules.
if [[ "${2:-}" == --partition || "${1:-}" == --partition ]]; then
    command -v ip >/dev/null
    command -v nft >/dev/null
    run_partition() {
        if [[ "$(id -u)" == 0 ]]; then
            PYTHONPATH="$tmp/site" python3 -B "$@"
        else
            sudo -n env PYTHONPATH="$tmp/site" python3 -B "$@"
        fi
    }
    # Keep exact successful stdout receipts in the private temporary directory.
    # pipefail prevents a failed drill from being treated as a successful tee.
    run_partition scripts/qualify_jetstream_partition.py --nats-server "$tmp/nats-server" | tee "$tmp/partition.json"
    command -v openssl >/dev/null
    run_partition scripts/qualify_jetstream_remote.py --nats-server "$tmp/nats-server" | tee "$tmp/python-tls.json"
    run_partition scripts/test_jetstream_external_preflight.py --nats-server "$tmp/nats-server"
    review_args=(--partition "$tmp/partition.json" "$(selected_digest "$tmp/partition.json")"
                 --python-tls "$tmp/python-tls.json" "$(selected_digest "$tmp/python-tls.json")")
    if [[ -n "${remote_worker:-}" ]]; then
        run_partition scripts/qualify_jetstream_remote.py --nats-server "$tmp/nats-server" --rust-test "$remote_worker" | tee "$tmp/rust-tls.json"
        review_args+=(--rust-tls "$tmp/rust-tls.json" "$(selected_digest "$tmp/rust-tls.json")")
    fi
    python3 -B scripts/review_jetstream_drills.py "${review_args[@]}"
fi
