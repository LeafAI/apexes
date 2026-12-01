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
PYTHONPATH="$tmp/site" python3 scripts/qualify_jetstream.py --nats-server "$tmp/nats-server"
PYTHONPATH="$tmp/site" python3 scripts/qualify_jetstream_replicas.py --nats-server "$tmp/nats-server"
PYTHONPATH="$tmp/site" python3 scripts/qualify_jetstream_scopes.py --nats-server "$tmp/nats-server"
PYTHONPATH="$tmp/site" python3 scripts/qualify_jetstream_acl.py --nats-server "$tmp/nats-server"
if [[ "${1:-}" == --rust ]]; then
    command -v openssl >/dev/null
    APEXES_TEST_NATS_SERVER="$tmp/nats-server" cargo test -p apexes-message-bus --locked --test jetstream_connection -- --ignored --test-threads=1
    APEXES_TEST_NATS_SERVER="$tmp/nats-server" cargo test -p apexes-message-bus --locked --test jetstream_publisher -- --ignored --test-threads=1
    APEXES_TEST_NATS_SERVER="$tmp/nats-server" cargo test -p apexes-engine --locked --bin apexes-engine inbox_backtest::tests::real_broker_gateway_to_engine_recovery -- --ignored --exact --test-threads=1
fi

# Opt-in privileged Linux qualification. The Python launcher creates a
# fresh outer network namespace before configuring any interfaces or rules.
if [[ "${2:-}" == --partition || "${1:-}" == --partition ]]; then
    command -v ip >/dev/null
    command -v nft >/dev/null
    if [[ "$(id -u)" == 0 ]]; then
        PYTHONPATH="$tmp/site" python3 -B scripts/qualify_jetstream_partition.py --nats-server "$tmp/nats-server"
    else
        sudo -n env PYTHONPATH="$tmp/site" python3 -B scripts/qualify_jetstream_partition.py --nats-server "$tmp/nats-server"
    fi
fi
