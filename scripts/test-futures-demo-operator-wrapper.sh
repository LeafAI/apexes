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
setup_flags=(--confirm-product binance-usdm-demo --confirm-owner-sha256 owner
    --confirm-runtime-db-sha256 runtime --confirm-plan-sha256 exact-bytes)
refuse observe 'config files/plan.json'
refuse provision 'config files/plan.json'
refuse provision 'config files/plan.json' "${setup_flags[@]}"
refuse observe 'config files/plan.json' "${setup_flags[@]}" --confirm-migration-db-sha256 migration
refuse observe 'config files/plan.json' "${setup_flags[@]}" --confirm-plan-sha256 another
refuse observe 'config files/plan.json' "${setup_flags[@]}" --max-orders 1
refuse observe 'config files/plan.json' --confirm-product binance-usdm-demo
refuse observe 'config files/plan.json' --confirm-product
refuse provision missing.json "${setup_flags[@]}" --confirm-migration-db-sha256 migration
bash "$WRAPPER" observe 'config files/plan.json' "${setup_flags[@]}"
mapfile -t args < "$APEXES_TEST_ARGV"
[[ "${args[7]}" == observe && "${args[8]}" == "$TMP/config files/plan.json" ]]
[[ "${args[*]:9}" == "${setup_flags[*]}" ]]
bash "$WRAPPER" provision 'config files/plan.json' "${setup_flags[@]}" --confirm-migration-db-sha256 migration
mapfile -t args < "$APEXES_TEST_ARGV"
[[ "${args[7]}" == provision && "${args[8]}" == "$TMP/config files/plan.json" ]]
[[ "${args[*]:9}" == "${setup_flags[*]} --confirm-migration-db-sha256 migration" ]]
refuse inspect-recovery 'config files/plan.json'
refuse inspect-recovery 'config files/plan.json' "${setup_flags[@]}" --confirm-migration-db-sha256 migration
refuse inspect-recovery 'config files/plan.json' "${setup_flags[@]}" --max-orders 1
refuse inspect-recovery 'config files/plan.json' "${setup_flags[@]}" --confirm-plan-sha256 duplicate
bash "$WRAPPER" inspect-recovery 'config files/plan.json' "${setup_flags[@]}"
mapfile -t args < "$APEXES_TEST_ARGV"
[[ "${args[7]}" == inspect-recovery && "${args[8]}" == "$TMP/config files/plan.json" ]]
[[ "${args[*]:9}" == "${setup_flags[*]}" ]]
refuse audit-recovery 'config files/plan.json' "${setup_flags[@]}"
refuse audit-recovery 'config files/plan.json' "${setup_flags[@]}" --confirm-epoch 1
refuse inspect-recovery 'config files/plan.json' "${setup_flags[@]}" --confirm-epoch 1
audit_flags=(--confirm-epoch 1 --confirm-session-id 1c5e0000-0000-4000-8000-000000000001)
refuse audit-recovery 'config files/plan.json' "${setup_flags[@]}" "${audit_flags[@]}" --confirm-session-id duplicate
bash "$WRAPPER" audit-recovery 'config files/plan.json' "${setup_flags[@]}" "${audit_flags[@]}"
mapfile -t args < "$APEXES_TEST_ARGV"
[[ "${args[7]}" == audit-recovery && "${args[8]}" == "$TMP/config files/plan.json" ]]
[[ "${args[*]:9}" == "${setup_flags[*]} ${audit_flags[*]}" ]]
refuse audit-recovery-income 'config files/plan.json' "${setup_flags[@]}"
refuse audit-recovery-income 'config files/plan.json' "${setup_flags[@]}" --confirm-epoch 1
refuse audit-recovery-income 'config files/plan.json' "${setup_flags[@]}" "${audit_flags[@]}" --max-orders 1
bash "$WRAPPER" audit-recovery-income 'config files/plan.json' "${setup_flags[@]}" "${audit_flags[@]}"
mapfile -t args < "$APEXES_TEST_ARGV"
[[ "${args[7]}" == audit-recovery-income && "${args[8]}" == "$TMP/config files/plan.json" ]]
[[ "${args[*]:9}" == "${setup_flags[*]} ${audit_flags[*]}" ]]
refuse audit-recovery-history 'config files/plan.json' "${setup_flags[@]}"
refuse audit-recovery-history 'config files/plan.json' "${setup_flags[@]}" --confirm-epoch 1
refuse audit-recovery-history 'config files/plan.json' "${setup_flags[@]}" "${audit_flags[@]}" --max-orders 1
bash "$WRAPPER" audit-recovery-history 'config files/plan.json' "${setup_flags[@]}" "${audit_flags[@]}"
mapfile -t args < "$APEXES_TEST_ARGV"
[[ "${args[7]}" == audit-recovery-history && "${args[8]}" == "$TMP/config files/plan.json" ]]
[[ "${args[*]:9}" == "${setup_flags[*]} ${audit_flags[*]}" ]]
echo 'Futures demo wrapper argument boundary passed (fake cargo)'
