#!/usr/bin/env python3
"""Run restricted PostgreSQL runtime refusal tests in an isolated local cluster."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from urllib.parse import quote

from qualify_postgres_backup import Cluster, run

ROOT = Path(__file__).resolve().parents[1]
SUITES = (
    (
        "oms_migration_owner_and_superuser_refused",
        "APEXES_POST_TRADE_TEST_POSTGRES_URL",
        "apexes-oms",
        "--lib",
        "migrations::tests::runtime_role_refuses_migration_owner_and_superuser_connections",
    ),
    (
        "account_catalog_migration_superuser_refused",
        "APEXES_CATALOG_HISTORY_TEST_POSTGRES_URL",
        "apexes-engine",
        "--test",
        "account_catalog",
        "catalog_runtime_constructor_refuses_migration_superuser",
    ),
    (
        "ems_migration_superuser_refused",
        "APEXES_EMS_TEST_POSTGRES_URL",
        "apexes-ems",
        "--test",
        "live_postgres",
        "restricted_runtime_constructor_refuses_migration_superuser",
    ),
)


def cargo_command(suite):
    name, _, package, *filters = suite
    return [
        "cargo", "test", "--locked", "--quiet", "-p", package,
        *filters, "--", "--ignored", "--test-threads=1",
    ]


def qualify(bindir):
    if os.geteuid() == 0:
        raise RuntimeError("run as an unprivileged user, never root")
    cargo = shutil.which("cargo")
    if cargo is None:
        raise RuntimeError("cargo is unavailable")
    binaries = Path(bindir).resolve()
    for name in ("initdb", "pg_ctl", "postgres"):
        if not (binaries / name).is_file():
            raise RuntimeError("PostgreSQL server binaries are incomplete")

    passed = []
    with tempfile.TemporaryDirectory(prefix="apexes-runtime-role-") as directory:
        root = Path(directory)
        with Cluster(root, binaries, "runtime-role") as cluster:
            url = (
                "postgres://qualification@localhost:5432/postgres?host="
                + quote(str(cluster.socket), safe="")
            )
            environment = os.environ.copy()
            environment.update({key: url for _, key, *_ in SUITES})
            environment["APEXES_POSTGRES_MIGRATION_URL"] = url
            migration = subprocess.run(
                ["cargo", "run", "--locked", "--quiet", "-p", "apexes-engine",
                 "--bin", "apexes-postgres-migrate"],
                cwd=ROOT, env=environment, capture_output=True, text=True,
                timeout=240, check=False,
            )
            if migration.returncode == 0 or "migration login must own a dedicated" not in migration.stderr:
                raise RuntimeError("migration binary did not refuse the superuser/public-schema fixture")
            untouched = cluster.sql(
                "SELECT to_regclass('oms_schema_migrations') IS NULL "
                "AND to_regclass('apexes_catalog_migration') IS NULL "
                "AND to_regclass('ems_schema_migrations') IS NULL "
                "AND to_regclass('release_promotion_stream') IS NULL"
            ).strip()
            if untouched != "t":
                raise RuntimeError("migration binary changed schema before refusing its principal")
            passed.append("migration_tool_refuses_superuser_before_ddl")
            for suite in SUITES:
                name = suite[0]
                result = subprocess.run(
                    cargo_command(suite), cwd=ROOT, env=environment,
                    capture_output=True, text=True, timeout=240, check=False,
                )
                if result.returncode != 0:
                    raise RuntimeError(f"{name} failed")
                passed.append(name)
            version = run(str(binaries / "postgres"), "--version").strip()
    return {
        "kind": "postgres_runtime_role_negative_qualification",
        "postgres": version,
        "passed_tests": passed,
        "migration_owner_and_superuser_refused": True,
        "migration_tool_refused_superuser_before_ddl": migration_tool_refused,
        "positive_restricted_login_qualified": False,
        "production_qualified": False,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pg-bindir", type=Path, required=True)
    args = parser.parse_args()
    try:
        result = qualify(args.pg_bindir)
    except (RuntimeError, OSError, subprocess.TimeoutExpired):
        print("PostgreSQL runtime-role qualification failed", file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
