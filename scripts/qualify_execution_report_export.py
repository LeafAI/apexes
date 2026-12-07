#!/usr/bin/env python3
"""Run the restricted execution-export test against its own private cluster."""
import argparse
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from urllib.parse import quote

from qualify_postgres_backup import Cluster

ROOT = Path(__file__).resolve().parents[1]
TEST = "readonly_execution_export_binds_principal_snapshot_and_window"


def qualify(bindir):
    if os.geteuid() == 0:
        raise RuntimeError("run as an unprivileged user")
    with tempfile.TemporaryDirectory(prefix="apx-report-", dir="/tmp") as directory:
        with Cluster(Path(directory), bindir.resolve(), "report") as cluster:
            environment = os.environ.copy()
            environment["APEXES_POST_TRADE_TEST_POSTGRES_URL"] = (
                "postgres://qualification@localhost:5432/postgres?host="
                + quote(str(cluster.socket), safe="")
            )
            result = subprocess.run(
                ["cargo", "test", "--locked", "-p", "apexes-oms",
                 "--test", "post_trade_report", TEST, "--", "--ignored",
                 "--exact", "--test-threads=1"],
                cwd=ROOT, env=environment, text=True, capture_output=True,
                timeout=240, check=False,
            )
            if result.returncode != 0 or "1 passed; 0 failed" not in result.stdout:
                print(result.stdout, end="")
                print(result.stderr, end="", file=sys.stderr)
                raise RuntimeError("restricted execution export test did not pass")
            print(result.stdout, end="")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pg-bindir", type=Path, required=True)
    args = parser.parse_args()
    try:
        qualify(args.pg_bindir)
    except (RuntimeError, OSError, subprocess.TimeoutExpired) as error:
        print(f"execution export qualification failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
