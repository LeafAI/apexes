#!/usr/bin/env python3
"""Reconcile the synthetic actual exporter queue shutdown, not live traffic."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile

import qualify_trace_export as fixture


def reconcile(raw):
    observed = fixture.metrics(raw)
    expected = {
        "dropped_spans_total": 5,
        "failed_export_spans_total": 0,
        "export_worker_active": 0,
        "export_queued_spans": 0,
        "export_inflight_spans": 0,
        "export_confirmed_spans_total": 0,
        "export_rejected_spans_total": 0,
        "export_unconfirmed_spans_total": 0,
        "export_batches_total": 0,
        "queue_admitted_spans_total": 1024,
        "queue_full_spans_total": 3,
        "queue_closed_spans_total": 2,
        "queue_abandoned_spans_total": 1024,
    }
    fixture.require(observed == expected, "synthetic queue counters disagree")
    return {
        "schema_version": 1,
        "kind": "synthetic_trace_queue_shutdown",
        "observation_attempts": 1029,
        "admitted": observed["queue_admitted_spans_total"],
        "full": observed["queue_full_spans_total"],
        "closed": observed["queue_closed_spans_total"],
        "abandoned": observed["queue_abandoned_spans_total"],
        "attempted_export_spans": 0,
        "metrics_sha256": hashlib.sha256(raw).hexdigest(),
        "settled_queue_reconciled": True,
        "production_delivery_qualified": False,
    }


def qualify(binary):
    binary = Path(binary).resolve(strict=True)
    with tempfile.TemporaryDirectory() as directory, tempfile.TemporaryFile() as output:
        result = subprocess.run(
            [str(binary)], cwd=directory, env={"APEXES_OTLP_LOCAL": "1"},
            stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.DEVNULL,
            timeout=15, preexec_fn=fixture.limit_output, check=False,
        )
        fixture.require(result.returncode == 0, "queue fixture process failed")
        output.seek(0)
        raw = output.read(fixture.MAX_OUTPUT+1)
        fixture.require(0 < len(raw) <= fixture.MAX_OUTPUT, "queue fixture output bounds")
    return reconcile(raw)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    args = parser.parse_args()
    try:
        result = qualify(args.binary)
    except (ValueError, OSError, subprocess.SubprocessError):
        print("Synthetic queue qualification refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
