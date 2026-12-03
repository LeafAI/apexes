#!/usr/bin/env python3
"""Run strategy and lifecycle recovery integration tests on disposable PostgreSQL.

The exchange and market-data interfaces are mocks; this is not live
exchange evidence. No existing database listener is used.
"""
import argparse
import json
import sys
import os
from pathlib import Path
import re
import tempfile
from urllib.parse import urlencode

from qualify_postgres_backup import Cluster
from strategy_recovery_process import run_case
import strategy_recovery_receipt as evidence

ROOT = Path(__file__).resolve().parents[1]
TESTS = (
    "strategy_recovery::coherent::managed_timer_empty_execution_and_historical_continuation",
    "strategy_recovery::coherent::committed_timer_continued_runtime_retention_and_history",
    "strategy_recovery::coherent::completed_direct_callbacks_and_checkpoint_commit_as_one_exact_boundary",
    "strategy_recovery::coherent::commit_failure_rolls_back_both_head_and_boundary_receipt",
    "strategy_recovery::coherent::combined_timer_attachment_rollback_preserves_claim_head_and_journal",
    "strategy_recovery::coherent::combined_timer_attachment_commit_and_independent_readback",
)
TRANSPORT_TESTS = (
    "strategy_recovery::coherent::ems_migration_commit_transport_faults_preserve_exact_schema_outcomes",
    "strategy_recovery::coherent::managed_startup_faults_on_ems_migration_commit_interruption",
    "strategy_recovery::coherent::managed_startup_faults_on_claim_commit_interruption",
    "strategy_recovery::coherent::atomic_batch_transport_faults_resolve_without_retry",
)
SCHEMA_GUARD_TESTS = (
    "strategy_recovery::coherent::atomic_writer_refuses_inflight_ems_schema_initialization",
    "strategy_recovery::coherent::opening_admission_refuses_inflight_ems_schema_initialization",
)
CANCELLATION_TESTS = (
    "strategy_recovery::coherent::atomic_final_stop_cancellation_during_database_wait",
    "strategy_recovery::coherent::managed_fresh_timer_cancellation_faults_gate_without_publication",
    "strategy_recovery::coherent::atomic_writer_cancellation_consumes_claim_and_preserves_head",
    "strategy_recovery::coherent::managed_startup_cancellation_faults_before_readiness",
)
CONCURRENCY_TESTS = (
    "strategy_recovery::coherent::atomic_batch_publication_refuses_competing_batch_writers",
    "strategy_recovery::coherent::atomic_writer_refuses_observed_claim_head_cycle",
    "strategy_recovery::coherent::atomic_writer_refuses_journal_committed_during_head_wait",
    "strategy_recovery::coherent::opening_admission_rechecks_history_committed_during_owner_wait",
)
LIFECYCLE_TESTS = (
    "lifecycle_recovery::restarted_reconciliation_never_infers_terminal_from_missing_exchange_order",
    "lifecycle_recovery::restarted_live_loop_seeds_owned_inventory_without_replaying_old_callbacks",
    "strategy_recovery::coherent::incomplete_fill_and_terminal_callback_prefixes_never_publish",
    "strategy_recovery::coherent::zero_fill_terminal_callback_is_included_in_the_coherent_boundary",
    "strategy_recovery::coherent::ems_checkpoint::completed_ems_parent_callbacks_and_child_journal_commit_as_one_boundary",
    "strategy_recovery::coherent::ems_checkpoint::ems_checkpoint_refuses_parent_callback_phase_mismatch_and_preserves_head",
    "lifecycle_recovery::ems_dispatch::repaired_ems_child_delivers_ordered_callbacks_after_live_runner_restart",
    "lifecycle_recovery::ems_dispatch::missing_ems_child_is_recreated_once_before_live_callbacks",
    "lifecycle_recovery::ems_dispatch::restarted_ems_child_missing_at_exchange_remains_open_without_callbacks",
    "lifecycle_recovery::ems_dispatch::committed_ems_child_fill_and_terminal_are_not_replayed_as_callback_receipts",
)
DISPATCH_TESTS = (
    "unresolved_child_marker_refuses_restart_without_submitting_replacement",
    "child_link_write_failure_is_repaired_on_restart_without_duplicate_submission",
)
EMS_TEST_DATABASE = "APEXES_EMS_TEST_POSTGRES_URL"
TEST_DATABASE = "APEXES_STRATEGY_RECOVERY_TEST_POSTGRES_URL"


def test_environment(socket):
    env = os.environ.copy()
    env[TEST_DATABASE] = "postgres://qualification@localhost/postgres?" + urlencode(
        {"host": str(socket)}
    )
    env[EMS_TEST_DATABASE] = env[TEST_DATABASE]
    env["RUSTFLAGS"] = "-D warnings"
    return env


def require_exact_pass(output, name, returncode):
    # Cargo --exact can return success even if a test was renamed or removed.
    tests = re.findall(r"^test (.+) \.\.\. (.+)$", output, re.M)
    summaries = re.findall(r"^test result: .+$", output, re.M)
    if (returncode != 0 or tests != [(name, "ok")] or len(summaries) != 1
            or not re.fullmatch(r"test result: ok\. 1 passed; 0 failed; 0 ignored;.*", summaries[0])):
        raise RuntimeError(f"recovery qualification failed: {name}")


def test_target(name):
    if name in DISPATCH_TESTS:
        return ("apexes-ems", "live_postgres")
    if name in TESTS + TRANSPORT_TESTS + SCHEMA_GUARD_TESTS + CANCELLATION_TESTS + CONCURRENCY_TESTS + LIFECYCLE_TESTS:
        return ("apexes-live-trading", "live_trading_integration")
    raise ValueError(f"unknown qualification case: {name}")


def qualify(binaries, tests=TESTS):
    if os.geteuid() == 0:
        raise RuntimeError("run as an unprivileged user, never root")
    # Resolve every case before provisioning any temporary cluster.
    # Reject empty or duplicate suites instead of reporting vacuous success.
    tests = tuple(tests)
    if not tests or len(set(tests)) != len(tests):
        raise ValueError("qualification requires nonempty distinct test cases")
    selections = [(name, *test_target(name)) for name in tests]
    records = []
    for name, package, target in selections:
        # Keep the Unix socket pathname short on platforms with small limits.
        # Cluster configures no TCP listener and a private socket directory.
        with tempfile.TemporaryDirectory(prefix="apx-r-", dir="/tmp") as directory:
            with Cluster(Path(directory), binaries, "recovery") as cluster:
                result = run_case(
                    ["cargo", "+1.99.0", "test", "--locked", "-p", package,
                     "--test", target, name, "--", "--ignored",
                     "--exact", "--test-threads=1"],
                    cwd=ROOT, env=test_environment(cluster.socket),
                )
                require_exact_pass(result.stdout, name, result.returncode)
                records.append(evidence.case_record(name, package, target, result.stdout))
                # Do not echo connection strings or unrelated build output.
                print(f"PASS {name}", flush=True)
    return records


def main():
    suites = {
        "timer": TESTS,
        "transport": TRANSPORT_TESTS,
        "schema-guard": SCHEMA_GUARD_TESTS,
        "cancellation": CANCELLATION_TESTS,
        "concurrency": CONCURRENCY_TESTS,
        "lifecycle": LIFECYCLE_TESTS,
        "dispatch": DISPATCH_TESTS,
    }
    suites["all"] = tuple(name for suite in suites.values() for name in suite)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pg-bindir", type=Path)
    parser.add_argument("--receipt", type=Path)
    parser.add_argument("--read-receipt", type=Path)
    parser.add_argument("--sha256")
    parser.add_argument("--suite", choices=tuple(suites), default="timer")
    args = parser.parse_args()
    tests = suites[args.suite]
    expected = [(name, *test_target(name)) for name in tests]
    if args.read_receipt is not None:
        if args.pg_bindir is not None or args.receipt is not None or args.sha256 is None:
            parser.error("offline review requires --read-receipt and --sha256 only")
        print(json.dumps(evidence.verify(args.read_receipt, args.sha256, args.suite, expected), sort_keys=True))
        return
    if args.pg_bindir is None or args.sha256 is not None:
        parser.error("qualification requires --pg-bindir; --sha256 is offline only")
    records = qualify(args.pg_bindir.resolve(), tests)
    if args.receipt is not None:
        digest = evidence.retain(args.receipt, evidence.encode(args.suite, expected, records))
        print(json.dumps({'receipt_sha256': digest, 'case_count': len(records)}, sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, RuntimeError, RecursionError):
        print("Synthetic strategy recovery qualification refused", file=sys.stderr)
        sys.exit(1)
