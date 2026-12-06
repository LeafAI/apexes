#!/usr/bin/env bash
# Strict operator plan/provision/observe entrypoint, not a trading launcher.
set +x
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
if [[ $# -eq 1 && "$1" == "--help" ]]; then
    printf '%s\n' 'Usage: run-futures-demo-operator.sh plan|provision|observe CONFIG.json' '       run-futures-demo-operator.sh inspect-db migration|runtime' 'Explicit demo startup checks only. No strategy execution or order submission.'
    exit 0
fi
if [[ $# -ne 2 ]]; then
    echo 'ERROR: expected explicit action and configuration or database role' >&2
    exit 2
fi
case "$1" in
    plan|provision|observe)
        [[ "$2" == /* ]] || set -- "$1" "$PWD/$2"
        [[ -f "$2" ]] || { echo 'ERROR: configuration file required' >&2; exit 2; }
        ;;
    inspect-db)
        [[ "$2" == "migration" || "$2" == "runtime" ]] || { echo 'ERROR: explicit database role required' >&2; exit 2; }
        ;;
    *) echo 'ERROR: unsupported action; see --help' >&2; exit 2 ;;
esac
command -v cargo >/dev/null || { echo 'ERROR: cargo required' >&2; exit 1; }
cd "$ROOT"
exec cargo run --locked -p apexes-engine --bin futures-demo-operator -- "$@"
