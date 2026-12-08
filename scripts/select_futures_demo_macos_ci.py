#!/usr/bin/env python3
"""Select only native Futures demo relevant PRs for expensive macOS CI."""
import argparse
from pathlib import Path

EXACT = {
    b"Cargo.lock", b"Cargo.toml", b"rust-toolchain", b"rust-toolchain.toml",
    b".cargo/config.toml", b".cargo/config",
    b"crates/apexes-engine/Cargo.toml",
    b"crates/apexes-market-data-gateway/Cargo.toml",
    b"crates/apexes-market-data-gateway/src/bin/apexes-futures-demo-gateway.rs",
    b"crates/apexes-strategy/src/drift_dsl/convert.rs",
    b"crates/apexes-strategy/src/drift_dsl/strategy.rs",
    b"crates/apexes-strategy/src/error.rs",
    b"crates/apexes-strategy/tests/futures_drift_intents.rs",
    b"deploy/strategy.futures-demo.example.drift",
    b"crates/apexes-engine/src/bin/futures-demo-operator.rs",
}
PREFIX = (
    b"crates/apexes-engine/src/bin/futures_demo_operator/",
    b"crates/apexes-engine/src/futures_demo",
    b"crates/apexes-market-data-gateway/src/futures_demo",
    b"crates/apexes-market-data/src/futures_demo",
    b"crates/apexes-oms/src/futures_demo",
    b"crates/apexes-gateway-binance/src/futures_demo",
)
SCRIPT_NAMES = {
    b"run-testnet.sh", b"run_testnet_futures_demo.py", b"test_run_testnet_product.py",
    b"stage_futures_demo_native.py", b"run_futures_demo_native.py",
    b"package_futures_demo_macos.py", b"qualify_futures_demo_macos.py",
    b"qualify_futures_demo_native.py", b"test_futures_demo_native.py",
    b"test_futures_demo_native_environment.py",
    b"run_futures_demo_relay.py", b"qualify_futures_demo_relay.py",
    b"test_futures_demo_native_relay.py",
    b"test_futures_demo_relay_readiness.py",
    b"test_package_futures_demo_macos.py", b"select_futures_demo_macos_ci.py",
    b"test_select_futures_demo_macos_ci.py",
    b"qualify_futures_demo_binary_evidence.py",
    b"qualify_futures_demo_archive_native.py", b"test_qualify_futures_demo_archive_native.py",
    b"review_futures_demo_operator.py", b"bundle_futures_demo_evidence.py",
    b"review_futures_demo_setup.py", b"bundle_futures_demo_setup.py",
    b"review_futures_demo_recovery.py", b"bundle_futures_demo_recovery.py",
    b"rehearse_futures_demo_recovery.py", b"test_rehearse_futures_demo_recovery.py",
    b"review_futures_demo_flat_readiness.py", b"test_review_futures_demo_flat_readiness.py",
    b"review_futures_demo_paired_audit.py", b"test_review_futures_demo_paired_audit.py",
    b"review_futures_demo_archived_audit.py", b"test_review_futures_demo_archived_audit.py",
    b"review_futures_demo_finalization.py", b"test_review_futures_demo_finalization.py",
    b"review_futures_demo_terminal.py", b"test_review_futures_demo_terminal.py",
    b"bundle_futures_demo_terminal.py", b"test_bundle_futures_demo_terminal.py",
    b"qualify_futures_demo_native_setup.py", b"test_qualify_futures_demo_native_setup.py",
    b"prepare_futures_demo_native_schema.py", b"prepare_futures_demo_schema.sql",
    b"test_prepare_futures_demo_native_schema.py",
    b"apply_futures_demo_native_grants.py", b"grant_futures_demo_runtime.sql",
    b"test_apply_futures_demo_native_grants.py", b"qualify_futures_demo_runtime_grants.py",
    b"prepare_futures_demo_workspace.py", b"test_prepare_futures_demo_workspace.py",
    b"test_review_futures_demo_recovery.py", b"test_bundle_futures_demo_recovery.py",
}


def required(raw):
    if raw and not raw.endswith(b"\x00"):
        raise ValueError("git diff must be NUL terminated")
    selected = False
    for path in raw.split(b"\x00")[:-1]:
        if not path or path.startswith(b"/") or b".." in path.split(b"/"):
            raise ValueError("invalid git diff path")
        if path in EXACT or path.startswith(PREFIX):
            selected = True
        if path.startswith(b"scripts/") and path[8:] in SCRIPT_NAMES:
            selected = True
    return selected


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("changes", type=Path)
    args = p.parse_args()
    print("required=" + ("true" if required(args.changes.read_bytes()) else "false"))


if __name__ == "__main__":
    main()
