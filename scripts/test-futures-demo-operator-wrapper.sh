#!/usr/bin/env bash
# Offline argument-boundary test. The fake cargo never invokes Rust or Binance.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
WRAPPER="$ROOT/scripts/run-futures-demo-operator.sh"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
mkdir -p "$TMP/bin" "$TMP/config files"
cat > "$TMP/bin/cargo" <<'FAKE'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$@" > "$APEXES_TEST_ARGV"
FAKE
chmod +x "$TMP/bin/cargo"
export PATH="$TMP/bin:$PATH"
export APEXES_TEST_ARGV="$TMP/argv"
cd "$TMP"
printf '{}\n' > 'config files/plan.json'
refuse() {
    rm -f "$APEXES_TEST_ARGV"
    if bash "$WRAPPER" "$@" > /dev/null 2>&1; then
        echo "unexpected successful wrapper invocation" >&2
        exit 1
    fi
    [[ ! -e "$APEXES_TEST_ARGV" ]]
}
refuse
refuse trade 'config files/plan.json'
refuse execute 'config files/plan.json'
refuse prepare-execute 'config files/plan.json'
refuse check-runtime 'config files/plan.json'
refuse check-runtime missing.json --confirm-plan-sha256 fixture
refuse prepare-execute missing.json --confirm-product binance-usdm-demo
refuse execute missing.json --confirm-product binance-usdm-demo
refuse observe 'config files/plan.json' --mainnet
refuse inspect-db runtime extra
refuse inspect-db spot
bash "$WRAPPER" --help | grep -q 'execute CONFIG.json'
bash "$WRAPPER" plan 'config files/plan.json'
mapfile -t args < "$APEXES_TEST_ARGV"
[[ "${args[0]}" == run && "${args[1]}" == --locked ]]
[[ "${args[7]}" == plan && "${args[8]}" == "$TMP/config files/plan.json" ]]
bash "$WRAPPER" execute 'config files/plan.json' --confirm-product binance-usdm-demo --confirm-owner-sha256 fixture --confirm-plan-sha256 exact-bytes --max-orders 1
mapfile -t args < "$APEXES_TEST_ARGV"
[[ "${args[7]}" == execute && "${args[8]}" == "$TMP/config files/plan.json" ]]
[[ "${args[9]}" == --confirm-product && "${args[10]}" == binance-usdm-demo ]]
[[ "${args[11]}" == --confirm-owner-sha256 && "${args[12]}" == fixture ]]
[[ "${args[13]}" == --confirm-plan-sha256 && "${args[14]}" == exact-bytes ]]
[[ "${args[15]}" == --max-orders && "${args[16]}" == 1 ]]
bash "$WRAPPER" prepare-execute 'config files/plan.json' --confirm-plan-sha256 exact-bytes
mapfile -t args < "$APEXES_TEST_ARGV"
[[ "${args[7]}" == prepare-execute && "${args[8]}" == "$TMP/config files/plan.json" ]]
[[ "${args[9]}" == --confirm-plan-sha256 && "${args[10]}" == exact-bytes ]]
bash "$WRAPPER" check-runtime 'config files/plan.json' --confirm-plan-sha256 exact-bytes
mapfile -t args < "$APEXES_TEST_ARGV"
[[ "${args[7]}" == check-runtime && "${args[8]}" == "$TMP/config files/plan.json" ]]
[[ "${args[9]}" == --confirm-plan-sha256 && "${args[10]}" == exact-bytes ]]
echo 'Futures demo wrapper argument boundary passed (fake cargo)'
