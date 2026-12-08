#!/usr/bin/env python3
"""Reproduce a selected signed complete/window partition using one sealed exporter.

Linux only. Conditional on the independently trusted exporter and authorized
read-only database. No production authorization or regulatory certification.
"""
import argparse
import os
from pathlib import Path
import subprocess
import sys
import time

import attest_execution_export as attest
import canary_audit as audit
import replay_execution_export as replay
import review_execution_windows as windows

MAX_CAMPAIGN_SECONDS = 600
MAX_TOTAL_REPLAY_BYTES = windows.MAX_TOTAL_REPORT_BYTES
require = audit.require


def replay_partition(args, environment=None, *, clock=time.monotonic):
    """Admission precedes ALL database calls; publish only after complete verification.

    Reuse the same sealed executable, authorized URL and exact selected input
    bytes for every export. Each restricted native call verifies the same
    independently selected journal digest. This is not one shared SQL
    transaction: no receipt claims continuous snapshot isolation.
    """
    env = replay.child_environment(os.environ if environment is None else environment)
    exporter_pin = audit.sha(args.exporter_sha256)
    signer_pin = audit.sha(args.signer_key_sha256)
    identity_pin = audit.sha(args.database_identity_sha256)
    journal_pin = audit.sha(args.journal_sha256)
    deadline = clock() + MAX_CAMPAIGN_SECONDS

    with windows.admitted_partition(args) as (partition, inputs):
        require(partition["signer_key_sha256"] == signer_pin,
                "partition signer differs from independent selection")
        require(partition["database_identity_sha256"] == identity_pin,
                "partition database differs from independent selection")
        require(partition["journal_sha256"] == journal_pin,
                "partition journal differs from independent selection")
        require(len(inputs) == len(partition["exports"]), "incomplete replay inventory")
        require(not args.output.exists() and not args.output.is_symlink(),
                "receipt destination already exists")
        results = []
        total = 0
        # Pin and seal exactly once. No path-based re-execution on later windows.
        with replay.pinned_exporter(args.exporter, exporter_pin) as fd:
            for index, (selection, retained, statement) in enumerate(inputs):
                remaining = deadline - clock()
                require(remaining > 0, "partition replay deadline exceeded")
                maximum = min(attest.MAX_REPORT, MAX_TOTAL_REPLAY_BYTES - total)
                require(maximum > 0, "partition replay output exceeds capacity")
                code, raw = replay.bounded_export(
                    fd, selection, env,
                    timeout=min(replay.MAX_REPLAY_SECONDS, remaining), maximum=maximum,
                )
                require(len(raw) <= maximum, "partition replay output exceeds capacity")
                total += len(raw)
                details = replay.verify_replay(selection, retained, raw, code)
                require(code == (0 if partition["snapshot_reconciled"] else 2),
                        "partition replay exit status differs")
                # Tie every replay result to its admitted signed member and order.
                results.append({
                    "index": index,
                    "report_kind": statement["report_kind"],
                    **partition["exports"][index],
                    "reported_exit_code": code,
                    **details,
                })
                require(clock() < deadline, "partition replay deadline exceeded")
        # No private per-member receipts; an exception at any point discards
        # the accumulated results. The context exit rechecks pinned evidence.
        receipt = {
            **partition,
            "kind": "selected_signed_execution_partition_replay",
            "exporter_sha256": exporter_pin,
            "exports": results,
            "replayed_export_count": len(results),
            "total_replayed_report_bytes": total,
            "all_exact_report_bytes_matched": all(
                item["exact_report_bytes_matched"] for item in results),
            "database_replayed": True,
            "selected_exporter_replay_matched": True,
            "single_shared_database_transaction": False,
            "exporter_build_provenance_verified": False,
            "external_custody_verified": False,
        }
    require(clock() < deadline, "partition replay deadline exceeded")
    audit.write_exclusive(args.output, audit.canonical(receipt))
    return receipt


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("manifest", "exporter"):
        parser.add_argument("--" + name, type=Path, required=True)
        parser.add_argument("--" + name + "-sha256", required=True)
    for name in ("signer-key", "database-identity", "journal"):
        parser.add_argument("--" + name + "-sha256", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        result = replay_partition(args)
    except (ValueError, TypeError, KeyError, OSError, OverflowError,
            RecursionError, subprocess.SubprocessError):
        # Never print the database URL, child stderr or selected report payload.
        print("signed execution partition replay refused", file=sys.stderr)
        return 1
    print(audit.canonical(result).decode("ascii"), end="")
    return 0 if result["snapshot_reconciled"] else 2


if __name__ == "__main__":
    sys.exit(main())
