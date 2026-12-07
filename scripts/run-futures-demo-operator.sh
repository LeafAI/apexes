#!/usr/bin/env bash
# Strict source-pinned demo operator entrypoint; execute is explicit opt-in.
set +x
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
if [[ $# -eq 1 && "$1" == "--help" ]]; then
    printf '%s\n' 'Usage: run-futures-demo-operator.sh plan CONFIG.json' '       run-futures-demo-operator.sh observe CONFIG.json --confirm-product binance-usdm-demo --confirm-owner-sha256 SHA256 --confirm-runtime-db-sha256 SHA256 --confirm-plan-sha256 SHA256' '       run-futures-demo-operator.sh provision CONFIG.json --confirm-product binance-usdm-demo --confirm-owner-sha256 SHA256 --confirm-runtime-db-sha256 SHA256 --confirm-plan-sha256 SHA256 --confirm-migration-db-sha256 SHA256' '       run-futures-demo-operator.sh inspect-db migration|runtime' '       run-futures-demo-operator.sh inspect-recovery CONFIG.json --confirm-product binance-usdm-demo --confirm-owner-sha256 SHA256 --confirm-runtime-db-sha256 SHA256 --confirm-plan-sha256 SHA256' '       run-futures-demo-operator.sh audit-recovery|audit-recovery-income|audit-recovery-history|audit-recovery-flat CONFIG.json --confirm-product binance-usdm-demo --confirm-owner-sha256 SHA256 --confirm-runtime-db-sha256 SHA256 --confirm-plan-sha256 SHA256 --confirm-epoch EPOCH --confirm-session-id UUID' '       run-futures-demo-operator.sh prepare-execute|check-runtime|execute CONFIG.json --confirm-product binance-usdm-demo --confirm-owner-sha256 SHA256 --confirm-runtime-db-sha256 SHA256 --confirm-plan-sha256 SHA256 --duration-seconds N --drain-seconds N --max-orders N --max-market-events N --market-source direct|loopback-relay --drain-policy observe-only|cancel-owned-order [--relay-port PORT]' '       run-futures-demo-operator.sh reconcile-terminal CONFIG.json --confirm-product binance-usdm-demo --confirm-owner-sha256 SHA256 --confirm-runtime-db-sha256 SHA256 --confirm-plan-sha256 SHA256 --confirm-epoch EPOCH --confirm-session-id UUID --confirm-pending-order UUID --confirm-inspection-sha256 SHA256 --confirm-history-selection-sha256 SHA256 --confirm-history-not-before-ms TIMESTAMP --confirm-journal-write reconcile-terminal-only' '       run-futures-demo-operator.sh inspect-local-archive|preserve-local-archive|audit-archived-flat|finalize-archived-flat|inspect-finalized-archive CONFIG.json --confirm-product binance-usdm-demo --confirm-owner-sha256 SHA256 --confirm-runtime-db-sha256 SHA256 --confirm-plan-sha256 SHA256 --confirm-migration-db-sha256 SHA256 --confirm-epoch EPOCH --confirm-session-id UUID [action-specific archive confirmations]' 'prepare-execute validates the selected plan and bounds offline; check-runtime inspects the dedicated runtime database without claiming ownership; execute can submit demo orders; never mainnet. Read the plan and independently verify identity before executing. Exit 3 means armed ownership retained.'
    exit 0
fi
if [[ $# -lt 2 ]]; then
    echo 'ERROR: expected explicit action and configuration or database role' >&2
    exit 2
fi
case "$1" in
    plan)
        [[ $# -eq 2 ]] || { echo 'ERROR: expected exactly one configuration' >&2; exit 2; }
        [[ "$2" == /* ]] || set -- "$1" "$PWD/$2"
        [[ -f "$2" ]] || { echo 'ERROR: configuration file required' >&2; exit 2; }
        ;;
    provision|observe|inspect-recovery|audit-recovery|audit-recovery-income|audit-recovery-history|audit-recovery-flat|reconcile-terminal)
        action="$1"
        config="$2"
        [[ "$config" == /* ]] || config="$PWD/$config"
        [[ -f "$config" ]] || { echo 'ERROR: configuration file required' >&2; exit 2; }
        shift 2
        # Reject missing, duplicate or unknown setup flags before cargo.
        # Preserve caller ordering and values without eval or word splitting.
        flags=("$@")
        seen=' '
        while [[ $# -gt 0 ]]; do
            flag="$1"
            case "$flag" in
                --confirm-product|--confirm-owner-sha256|--confirm-runtime-db-sha256|--confirm-plan-sha256) ;;
                --confirm-epoch|--confirm-session-id)
                    [[ "$action" == audit-recovery || "$action" == audit-recovery-income || "$action" == audit-recovery-history || "$action" == audit-recovery-flat || "$action" == reconcile-terminal ]] || { echo 'ERROR: recovery marker confirmation is audit-only' >&2; exit 2; }
                    ;;
                --confirm-pending-order|--confirm-inspection-sha256|--confirm-history-selection-sha256|--confirm-history-not-before-ms|--confirm-journal-write)
                    [[ "$action" == reconcile-terminal ]] || { echo 'ERROR: journal confirmation is reconciliation-only' >&2; exit 2; }
                    ;;
                --confirm-migration-db-sha256)
                    [[ "$action" == provision ]] || { echo 'ERROR: migration confirmation is provision-only' >&2; exit 2; }
                    ;;
                *) echo 'ERROR: unsupported setup confirmation' >&2; exit 2 ;;
            esac
            [[ $# -ge 2 && -n "$2" && "$2" != --* && "$seen" != *" $flag "* ]] ||
                { echo 'ERROR: setup confirmation missing or duplicated' >&2; exit 2; }
            seen="$seen$flag "
            shift 2
        done
        for flag in --confirm-product --confirm-owner-sha256 --confirm-runtime-db-sha256 --confirm-plan-sha256; do
            [[ "$seen" == *" $flag "* ]] || { echo 'ERROR: explicit setup confirmations required' >&2; exit 2; }
        done
        if [[ "$action" == provision && "$seen" != *" --confirm-migration-db-sha256 "* ]]; then
            echo 'ERROR: explicit migration database confirmation required' >&2
            exit 2
        fi
        if [[ "$action" == audit-recovery || "$action" == audit-recovery-income || "$action" == audit-recovery-history || "$action" == audit-recovery-flat || "$action" == reconcile-terminal ]]; then
            for flag in --confirm-epoch --confirm-session-id; do
                [[ "$seen" == *" $flag "* ]] || { echo 'ERROR: explicit original recovery marker required' >&2; exit 2; }
            done
        fi
        if [[ "$action" == reconcile-terminal ]]; then
            for flag in --confirm-pending-order --confirm-inspection-sha256 --confirm-history-selection-sha256 --confirm-history-not-before-ms --confirm-journal-write; do
                [[ "$seen" == *" $flag "* ]] || { echo 'ERROR: explicit journal-write confirmations required' >&2; exit 2; }
            done
        fi
        set -- "$action" "$config" "${flags[@]}"
        ;;
    inspect-local-archive|preserve-local-archive|audit-archived-flat|finalize-archived-flat|inspect-finalized-archive)
        action="$1"
        config="$2"
        [[ "$config" == /* ]] || config="$PWD/$config"
        [[ -f "$config" ]] || { echo 'ERROR: configuration file required' >&2; exit 2; }
        shift 2
        flags=("$@")
        required_flags=(--confirm-product --confirm-owner-sha256 --confirm-runtime-db-sha256 --confirm-plan-sha256 --confirm-migration-db-sha256 --confirm-epoch --confirm-session-id)
        case "$action" in
            preserve-local-archive) required_flags+=(--confirm-archive-sha256 --confirm-archive-write) ;;
            audit-archived-flat) required_flags+=(--confirm-archive-sha256 --confirm-inspection-sha256) ;;
            inspect-finalized-archive) required_flags+=(--confirm-archive-sha256 --confirm-archive-bytes --confirm-order-count --confirm-fill-count) ;;
            finalize-archived-flat) required_flags+=(--confirm-archive-sha256 --confirm-archive-bytes --confirm-order-count --confirm-fill-count --confirm-inspection-sha256 --confirm-history-selection-sha256 --confirm-history-not-before-ms --confirm-dedicated-account --confirm-finalization-write) ;;
        esac
        seen=' '
        while [[ $# -gt 0 ]]; do
            flag="$1"
            allowed=false
            for permitted in "${required_flags[@]}"; do
                [[ "$flag" != "$permitted" ]] || allowed=true
            done
            [[ "$allowed" == true && $# -ge 2 && -n "$2" && "$2" != --* && "$seen" != *" $flag "* ]] ||
                { echo 'ERROR: archive confirmation missing, unsupported or duplicated' >&2; exit 2; }
            seen="$seen$flag "
            shift 2
        done
        for flag in "${required_flags[@]}"; do
            [[ "$seen" == *" $flag "* ]] || { echo 'ERROR: explicit archive confirmations required' >&2; exit 2; }
        done
        set -- "$action" "$config" "${flags[@]}"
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
