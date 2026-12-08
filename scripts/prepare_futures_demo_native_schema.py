#!/usr/bin/env python3
"""Prepare only the fresh canonical schema for a selected Futures demo.

Existing independently selected database and roles are required.
The explicit administrator action never creates accounts, credentials,
tables, owners, role defaults, trading sessions or retries.
"""
import argparse
import json
from pathlib import Path
import sys

import apply_futures_demo_native_grants as grants
import review_futures_demo_operator as r

SQL = "prepare_futures_demo_schema.sql"
VERSION = "apexes-futures-demo-portable-schema-v1"


def selected(args, install):
    grants.validate_connection(args)
    r.require(args.product == r.PRODUCT, "selected demo product required")
    r.digest(args.credential_sha256, "selected credential digest")
    names = ("admin_role_oid", "migration_role_oid", "runtime_role_oid")
    for name in names:
        r.integer(getattr(args, name), 1, 2**32 - 1, "selected role OID")
    r.require(len({getattr(args, name) for name in names}) == 3,
              "distinct role OIDs required")
    sql = grants.selected_sql(args, install, SQL)
    fields = ("database_name", "database_oid", "admin_role", "migration_role",
              "runtime_role", *names, "credential_sha256")
    return sql, {name: str(getattr(args, name)) for name in fields}


def perform(args, install, environ=None):
    sql, pins = selected(args, install)
    applied = False
    if args.action == "apply":
        r.require(args.confirm == "fresh-demo-schema-only" and args.psql is not None,
                  "explicit fresh schema administrator confirmation required")
        grants.apply_sql(args, pins, sql, environ)
        applied = True
    else:
        r.require(args.confirm is None and args.psql is None,
                  "offline review forbids administrator execution options")
    return {
        "version": VERSION, "product": r.PRODUCT, "action": args.action,
        "manifest_sha256": args.manifest_sha256, "sql_sha256": args.sql_sha256,
        "credential_sha256": args.credential_sha256,
        "schema": "apexes_futures_demo_" + args.credential_sha256[:40],
        "database_oid": args.database_oid,
        "admin_role_oid": args.admin_role_oid, "migration_role_oid": args.migration_role_oid,
        "runtime_role_oid": args.runtime_role_oid, "connection_policy": args.connection,
        "administrator_process_succeeded": applied,
        "schema_creation_reported": applied,
        "independent_role_connection_inspection_required": True,
        "owner_provisioning_required": True,
        "initial_runtime_grants_required": True,
        "physical_database_identity_verified": False,
        "owner_provisioned": False, "ownership_reserved": False,
        "exchange_state_verified": False, "strategy_execution_enabled": False,
        "authenticated_demo_qualification_claimed": False, "automatic_restart_allowed": False,
    }


def parser():
    p = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    p.add_argument("action", choices=("review", "apply"))
    for field in ("manifest-sha256", "sql-sha256", "product", "credential-sha256",
                  "database-name", "admin-role", "migration-role", "runtime-role", "host"):
        p.add_argument("--" + field, required=True)
    for field in ("database-oid", "admin-role-oid", "migration-role-oid", "runtime-role-oid", "port"):
        p.add_argument("--" + field, required=True, type=int)
    p.add_argument("--connection", choices=("local", "tls"), required=True)
    p.add_argument("--psql")
    p.add_argument("--confirm")
    return p


def main():
    try:
        result = perform(parser().parse_args(), Path(__file__).absolute().parent)
    except (r.Refusal, OSError, ValueError, KeyError, TypeError, RecursionError):
        print("Futures demo schema preparation refused or uncertain; inspect original database",
              file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
