#!/usr/bin/env python3
"""Run real PostgresEms restart qualification against a disposable local cluster."""

import argparse
import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path
from urllib.parse import quote

from qualify_postgres_backup import Cluster

ROOT = Path(__file__).resolve().parents[1]


def cargo_binary():
    candidate = shutil.which("cargo")
    if candidate is None:
        raise RuntimeError("cargo is required to run the EMS restart qualification")
    return candidate


def database_url(socket: Path) -> str:
    # SQLx/libpq accept the Unix socket directory as the PostgreSQL `host`
    # connection parameter. Percent-encoding keeps path characters in the
    # connection parameter instead of changing the URL query structure.
    return f"postgres://qualification@localhost/postgres?host={quote(str(socket), safe='')}"


def qualify(pg_bindir: Path) -> dict:
    if os.geteuid() == 0:
        raise RuntimeError("run as an unprivileged user, never root")
    cargo = cargo_binary()
    with tempfile.TemporaryDirectory(prefix="aer-") as directory:
        root = Path(directory)
        with Cluster(root, pg_bindir, "ems-restart") as cluster:
            env = os.environ.copy()
            env["APEXES_TEST_POSTGRES_URL"] = database_url(cluster.socket)
            command = [
                cargo, "test", "--locked", "-p", "apexes-ems", "--lib",
                "postgres::tests::iceberg_restart", "--", "--ignored", "--nocapture",
            ]
            result = subprocess.run(
                command, cwd=ROOT, env=env, text=True, capture_output=True,
                timeout=300, check=False,
            )
            if result.returncode:
                raise RuntimeError(
                    "PostgresEms restart tests failed:\n"
                    + result.stdout[-12000:] + result.stderr[-12000:]
                )
            version = subprocess.run(
                [str(pg_bindir / "postgres"), "--version"], text=True,
                capture_output=True, timeout=10, check=True,
            ).stdout.strip()
            return {
                "schema_version": 1,
                "qualification": "synthetic-postgres-ems-restart",
                "postgres_version": version,
                "tests": [
                    "iceberg_restart_waits_for_every_retained_child_before_dispatch",
                    "iceberg_restart_refuses_missing_retained_child_instead_of_resubmitting",
                    "iceberg_restart_refuses_non_contiguous_child_journal",
                ],
                "passed": True,
                "production_qualified": False,
                "exchange_account_reconciled": False,
                "live_execution_authorized": False,
                "stdout": result.stdout[-4000:],
            }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pg-bindir", type=Path, required=True)
    evidence = qualify(parser.parse_args().pg_bindir)
    print(json.dumps(evidence, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
