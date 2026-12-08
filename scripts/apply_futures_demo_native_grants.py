#!/usr/bin/env python3
"""Apply the selected, packaged initial demo runtime grants, explicitly.

Never provisions, executes a strategy, connects to Binance, repairs an
existing owner or retries an ambiguous administrator operation. A trusted
private installation and separately reviewed pins are prerequisites.
"""
import argparse
import ipaddress
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys

import review_futures_demo_operator as r
import review_futures_demo_setup as setup
import run_futures_demo_native as native

SQL = "grant_futures_demo_runtime.sql"
VERSION = "apexes-futures-demo-portable-grants-v1"
IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,62}", re.ASCII)
HOSTNAME = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9.-]{0,251}[A-Za-z0-9])?", re.ASCII)
PG_AUTH = ("PGPASSFILE", "PGPASSWORD", "PGSSLROOTCERT", "PGSSLCERT", "PGSSLKEY",
           "PGSSLCRL", "PGSSLCRLDIR", "PGSSLPASSWORD")
TIMEOUT = 45


def identifier(value):
    r.require(type(value) is str and IDENTIFIER.fullmatch(value) is not None,
              "explicit simple database and role identifiers required")
    return value


def local_host(host):
    r.require(type(host) is str and 0 < len(host) <= 1024 and
              all(32 < ord(c) < 127 for c in host) and "," not in host,
              "explicit single PostgreSQL host required")
    if host.startswith("/"):
        r.require(Path(host).is_absolute() and ".." not in Path(host).parts,
                  "explicit local socket directory required")
        return True
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        r.require(HOSTNAME.fullmatch(host) is not None, "invalid PostgreSQL hostname")
        return False
    return address.is_loopback


def validate_connection(args):
    for name in ("database_name", "migration_role", "runtime_role", "admin_role"):
        identifier(getattr(args, name))
    r.require(len({args.migration_role, args.runtime_role, args.admin_role}) == 3,
              "distinct administrator, migration and runtime roles required")
    r.integer(args.database_oid, 1, 2**32 - 1, "database OID")
    r.integer(args.port, 1, 65535, "database port")
    is_local = local_host(args.host)
    r.require(args.connection == ("local" if is_local else "tls"),
              "remote connections require explicit verified TLS; local requires socket or loopback")


def selected_sql(args, install, name):
    root = os.lstat(install)
    r.require(stat.S_ISDIR(root.st_mode) and root.st_uid == os.geteuid()
              and root.st_mode & 0o077 == 0, "private installation directory required")

    # Read exact independently selected bytes into memory. The SQL is
    # subsequently supplied by stdin, never reopened via a mutable pathname.
    manifest = r.decode_artifact(r.read_pinned_bytes(install / "manifest.json",
                                                    args.manifest_sha256, private=True))
    r.keys(manifest, {"package_version", "product", "files", "native_binary_sha256",
                      "authenticated_demo_qualification_claimed"}, "installation manifest")
    r.require(manifest["package_version"] == native.PACKAGE_VERSION
              and manifest["product"] == r.PRODUCT
              and manifest["authenticated_demo_qualification_claimed"] is False,
              "selected installation version or product mismatch")
    r.keys(manifest["files"], native.SUPPORT | {native.BIN}, "installation members")
    r.require(set(os.listdir(install)) == set(manifest["files"]) | {"manifest.json"},
              "installation membership mismatch")
    r.digest(manifest["native_binary_sha256"], "manifest binary digest")
    sql = r.read_pinned_bytes(install / name, args.sql_sha256, private=True)
    r.require(manifest["files"][name] == {"sha256": args.sql_sha256, "bytes": len(sql)},
              "packaged SQL identity mismatch")

    return sql


def selected(args, install):
    validate_connection(args)
    sql = selected_sql(args, install, SQL)
    provision = argparse.Namespace(
        action="provision", product=args.product, plan_sha256=args.plan_sha256,
        owner_sha256=args.owner_sha256, runtime_database_sha256=args.runtime_database_sha256,
        migration_database_sha256=args.migration_database_sha256,
        receipt_sha256=args.provision_sha256, receipt_missing=False,
        observed_exit_code=args.provision_exit, **dict.fromkeys(setup.CONTRACT_ARGS))
    plan_raw = r.read_pinned_bytes(args.plan, args.plan_sha256)
    receipt_raw = r.read_pinned_bytes(args.provision, args.provision_sha256)
    review = setup.summarize(provision, plan_raw, receipt_raw)
    r.require(review["local_evidence_status"] == "local_consistent"
              and review["local_outcome"] == "local_provision_report",
              "successful independently selected provision receipt required")
    plan = r.decode_artifact(plan_raw)
    pins = {
        "database_name": args.database_name,
        "database_oid": str(args.database_oid),
        "schema_name": plan["schema"],
        "migration_role": args.migration_role,
        "runtime_role": args.runtime_role,
        "credential_sha256": plan["credential_sha256"],
        "owner_sha256": plan["owner_sha256"],
        "migration_database_sha256": args.migration_database_sha256,
        "runtime_database_sha256": args.runtime_database_sha256,
    }
    return sql, pins


def admin_environment(environ, connection):
    # No generic database URLs, exchange credentials, implicit host/user,
    # service aliases, startup options, preload libraries or psql rc files.
    env = {k: environ[k] for k in PG_AUTH if k in environ}
    for key in ("HOME", "PATH", "SYSTEMROOT"):
        if key in environ:
            env[key] = environ[key]
    env.update(LC_ALL="C", PGCONNECT_TIMEOUT="5",
               PGSSLMODE="verify-full" if connection == "tls" else "disable",
               PGGSSENCMODE="disable")
    return env


def command(args, pins):
    path = Path(args.psql)
    r.require(path.is_absolute(), "explicit absolute trusted psql executable required")
    info = path.stat()
    r.require(stat.S_ISREG(info.st_mode) and info.st_mode & 0o111,
              "trusted psql executable required")
    result = [str(path), "-X", "--no-password", "-qAt", "-v", "ON_ERROR_STOP=1",
              "-h", args.host, "-p", str(args.port), "-U", args.admin_role,
              "-d", args.database_name]
    for key, value in pins.items():
        result.extend(("-v", key + "=" + value))
    return result + ["-f", "-"]


def apply_sql(args, pins, sql, environ):
    argv = command(args, pins)
    # The SQL owns the transaction, lock and full catalog/ACL checks.
    # No stdout or stderr is retained: errors may contain server-side
    # connection details. A timeout or failure is not proof of rollback.
    try:
        completed = subprocess.run(argv, input=sql, stdout=subprocess.DEVNULL,
                                   stderr=subprocess.DEVNULL, timeout=TIMEOUT,
                                   env=admin_environment(os.environ if environ is None else environ,
                                                         args.connection),
                                   check=False)
    except (OSError, subprocess.SubprocessError):
        raise r.Refusal("administrator process unavailable or uncertain; inspect original database") from None
    r.require(completed.returncode == 0,
              "administrator process refused or uncertain; inspect original database")


def perform(args, install, environ=None):
    sql, pins = selected(args, install)
    applied = False
    if args.action == "apply":
        r.require(args.confirm == "initial-demo-runtime-grants" and args.psql is not None,
                  "explicit initial grants administrator confirmation required")
        apply_sql(args, pins, sql, environ)
        applied = True
    else:
        r.require(args.confirm is None and args.psql is None,
                  "offline review forbids administrator execution options")
    return {
        "version": VERSION, "product": r.PRODUCT, "action": args.action,
        "manifest_sha256": args.manifest_sha256, "sql_sha256": args.sql_sha256,
        "plan_sha256": args.plan_sha256, "provision_sha256": args.provision_sha256,
        "owner_sha256": pins["owner_sha256"], "schema": pins["schema_name"],
        "migration_database_sha256": args.migration_database_sha256,
        "runtime_database_sha256": args.runtime_database_sha256,
        "database_oid": args.database_oid,
        "connection_policy": args.connection,
        "selected_provision_locally_consistent": True,
        "administrator_process_succeeded": applied,
        "runtime_preflight_required": True,
        "physical_database_identity_verified": False,
        "exchange_state_verified": False,
        "authenticated_demo_qualification_claimed": False,
        "ownership_reserved": False,
        "strategy_execution_enabled": False,
        "automatic_restart_allowed": False,
    }


def parser():
    p = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    p.add_argument("action", choices=("review", "apply"))
    for field in ("manifest-sha256", "sql-sha256", "plan", "plan-sha256",
                  "provision", "provision-sha256", "product", "owner-sha256",
                  "runtime-database-sha256", "migration-database-sha256",
                  "database-name", "migration-role", "runtime-role", "admin-role", "host"):
        p.add_argument("--" + field, required=True)
    for field in ("provision-exit", "database-oid", "port"):
        p.add_argument("--" + field, required=True, type=int)
    p.add_argument("--connection", choices=("local", "tls"), required=True)
    p.add_argument("--psql")
    p.add_argument("--confirm")
    return p


def main():
    try:
        result = perform(parser().parse_args(), Path(__file__).absolute().parent)
    except (r.Refusal, OSError, ValueError, KeyError, TypeError, RecursionError):
        # Deliberately generic: neither paths, credential environment nor
        # database diagnostics are emitted, including on uncertain outcomes.
        print("Futures demo grants refused or uncertain; inspect selected inputs and original database",
              file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
