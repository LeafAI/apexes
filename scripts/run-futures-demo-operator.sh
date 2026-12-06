#!/usr/bin/env bash
# Strict source-pinned demo operator entrypoint; execute is explicit opt-in.
set +x
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
if [[ $# -eq 1 && "$1" == "--help" ]]; then
    printf '%s\n' 'Usage: run-futures-demo-operator.sh plan|provision|observe CONFIG.json' '       run-futures-demo-operator.sh inspect-db migration|runtime' '       run-futures-demo-operator.sh prepare-execute|check-runtime|execute CONFIG.json --confirm-product binance-usdm-demo --confirm-owner-sha256 SHA256 --confirm-runtime-db-sha256 SHA256 --confirm-plan-sha256 SHA256 --duration-seconds N --drain-seconds N --max-orders N --max-market-events N --market-source direct|loopback-relay --drain-policy observe-only|cancel-owned-order [--relay-port PORT]' 'prepare-execute validates the selected plan and bounds offline; check-runtime inspects the dedicated runtime database without claiming ownership; execute can submit demo orders; never mainnet. Read the plan and independently verify identity before executing. Exit 3 means armed ownership retained.'
    exit 0
fi
if [[ $# -lt 2 ]]; then
    echo 'ERROR: expected explicit action and configuration or database role' >&2
    exit 2
fi
case "$1" in
    plan|provision|observe)
        [[ $# -eq 2 ]] || { echo 'ERROR: expected exactly one configuration' >&2; exit 2; }
        [[ "$2" == /* ]] || set -- "$1" "$PWD/$2"
        [[ -f "$2" ]] || { echo 'ERROR: configuration file required' >&2; exit 2; }
        ;;
    prepare-execute|check-runtime|execute)
        action="$1"
        [[ $# -gt 2 ]] || { echo 'ERROR: execution requires explicit confirmations and limits; see --help' >&2; exit 2; }
        config="$2"
        [[ "$config" == /* ]] || config="$PWD/$config"
        [[ -f "$config" ]] || { echo 'ERROR: configuration file required' >&2; exit 2; }
        shift 2
        set -- "$action" "$config" "$@"
        ;;
    inspect-db)
        [[ $# -eq 2 ]] || { echo 'ERROR: expected exactly one database role' >&2; exit 2; }
        [[ "$2" == "migration" || "$2" == "runtime" ]] || { echo 'ERROR: explicit database role required' >&2; exit 2; }
        ;;
    *) echo 'ERROR: unsupported action; see --help' >&2; exit 2 ;;
esac
command -v cargo >/dev/null || { echo 'ERROR: cargo required' >&2; exit 1; }
cd "$ROOT"
exec cargo run --locked -p apexes-engine --bin futures-demo-operator -- "$@"
