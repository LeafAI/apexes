#!/usr/bin/env python3
"""Run the integrated live context fixture against its own private cluster."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from urllib.parse import quote

from qualify_postgres_backup import Cluster
from canary_audit import canonical
from review_context_qualification import review_one

ROOT = Path(__file__).resolve().parents[1]
TEST = "context_qualification::tests::context_qualification_integrates_managed_gateway_and_market_callbacks"
MARKER = "CONTEXT_REVIEW_FIXTURE "


def review_fixture_output(stdout):
    cases = []
    for line in stdout.splitlines():
        if MARKER not in line:
            continue
        case = json.loads(line.split(MARKER, 1)[1])
        expected = case["expected"]
        product = case["receipt"]["receipt"]["asset_class"]
        reviewed = review_one(product, case["selection_json"].encode("utf-8"),
                              canonical(case["receipt"]), 0 if expected else 2)
        if reviewed["selected_source_claim_complete"] is not expected:
            raise RuntimeError("native fixture review outcome mismatch")
        cases.append((product, expected))
    if (len(cases) != 10 or cases.count(("Spot", True)) != 1
            or cases.count(("Perpetual", True)) != 1
            or cases.count(("Spot", False)) != 5
            or cases.count(("Perpetual", False)) != 3):
        raise RuntimeError("native fixture review inventory incomplete")
    return len(cases)


def qualify(bindir):
    if os.geteuid() == 0:
        raise RuntimeError("run as an unprivileged user")
    with tempfile.TemporaryDirectory(prefix="apx-context-", dir="/tmp") as directory:
        with Cluster(Path(directory), bindir.resolve(), "context") as cluster:
            environment = os.environ.copy()
            environment["APEXES_CONTEXT_QUALIFICATION_POSTGRES_URL"] = (
                "postgres://qualification@localhost:5432/postgres?host="
                + quote(str(cluster.socket), safe="")
            )
            result = subprocess.run(
                ["cargo", "test", "--locked", "-p", "apexes-live-trading",
                 "--lib", TEST, "--", "--ignored",
                 "--exact", "--test-threads=1", "--nocapture"],
                cwd=ROOT, env=environment, text=True, capture_output=True,
                timeout=240, check=False,
            )
            if result.returncode != 0 or "1 passed; 0 failed" not in result.stdout:
                print(result.stdout, end="")
                print(result.stderr, end="", file=sys.stderr)
                raise RuntimeError("integrated live context test did not pass")
            reviewed = review_fixture_output(result.stdout)
            print("\n".join(line for line in result.stdout.splitlines() if MARKER not in line))
            print(f"Offline reviewer checked {reviewed} native synthetic receipt cases")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pg-bindir", type=Path, required=True)
    args = parser.parse_args()
    try:
        qualify(args.pg_bindir)
    except (RuntimeError, ValueError, OSError, subprocess.TimeoutExpired) as error:
        print(f"live context qualification failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
