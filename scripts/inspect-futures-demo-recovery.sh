#!/usr/bin/env bash
# Read only the dedicated Futures demo OMS journal. No exchange or owner mutation.
set +x
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
if [[ $# -eq 1 && "$1" == "--help" ]]; then
    printf '%s\n' 'Usage: inspect-futures-demo-recovery.sh CREDENTIAL_SHA256 CONFIGURATION_SHA256 DATABASE_SHA256 SYMBOL LEVERAGE isolated|cross MIN_AVAILABLE_USDT' 'Requires APEXES_FUTURES_DEMO_DATABASE_URL. No exchange connection, marker reset, or trading.'
    exit 0
fi
if [[ $# -ne 7 ]]; then
    echo 'ERROR: expected seven explicit owner/database arguments; see --help' >&2
    exit 2
fi
if [[ -z "${APEXES_FUTURES_DEMO_DATABASE_URL:-}" ]]; then
    echo 'ERROR: dedicated demo database URL required' >&2
    exit 2
fi
command -v cargo >/dev/null || { echo 'ERROR: cargo required' >&2; exit 1; }
exec cargo run --locked -p apexes-oms --example futures_demo_recovery -- "$@"
