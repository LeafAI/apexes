#!/usr/bin/env bash
# Binance USD-M Futures DEMO only: read-only preflight and manual test orders.
# This is NOT the Apexes strategy launcher (the live engine is Spot-only).
# See --help. Never falls back to mainnet, never starts the Spot operator.
set +x
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
command -v python3 >/dev/null || { echo "ERROR: python3 is required" >&2; exit 1; }
exec python3 -B "$ROOT/scripts/futures_testnet.py" "$@"
