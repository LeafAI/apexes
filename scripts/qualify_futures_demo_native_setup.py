#!/usr/bin/env python3
"""Qualify initial native Futures demo database readiness, without exchange access.

Only inspect-db (each selected role) and check-runtime are invoked. No
provision, administrator SQL, observe, recovery, execute or automatic retry.
A positive report is local process evidence, not permission to trade.
"""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

import prepare_futures_demo_workspace as w
import review_futures_demo_operator as r
import review_futures_demo_setup as setup
import run_futures_demo_native as native

VERSION = "apexes-futures-demo-native-setup-check-v1"
MIGRATION = "APEXES_FUTURES_DEMO_MIGRATION_DATABASE_URL"
RUNTIME = "APEXES_FUTURES_DEMO_DATABASE_URL"
WORKSPACE_MANIFEST = "workspace-manifest.json"
RECEIPTS = {"migration": "migration.stdout", "runtime": "runtime.stdout",
            "check-runtime": "runtime-preflight.stdout"}
INPUTS = w.MEMBERS | {WORKSPACE_MANIFEST}
OUTPUTS = INPUTS | set(RECEIPTS.values())
MANIFEST = "manifest.json"
AUTHORITY = w.AUTHORITY | {"owner_provisioned_by_check", "runtime_grants_modified_by_check",
                           "venue_contacted_by_check", "initial_setup_authorizes_execution"}


def workspace_files(root, args, copied=False):
    # All member hashes are selected by the independently pinned workspace
    # manifest, and its canonical content is independently reconstructed.
    w.private_root(root)
    marker = WORKSPACE_MANIFEST if copied else w.MANIFEST
    if not copied:
        r.require(set(os.listdir(root)) == w.MEMBERS | {marker}, "workspace membership")
    raw = w.read(root, marker, args.workspace_sha256)
    manifest = r.decode_artifact(raw)
    r.require(type(manifest) is dict and type(manifest.get("files")) is dict and
              set(manifest["files"]) == w.MEMBERS, "workspace manifest members")
    files = {}
    for name in w.MEMBERS:
        record = manifest["files"][name]
        r.keys(record, {"sha256", "bytes"}, "workspace member")
        files[name] = w.read(root, name, record["sha256"])
    expected = w.manifest(files, args.binary_sha256, args.selection_sha256, args.source_sha256)
    r.require(raw == w.encoded(expected), "workspace manifest mismatch")
    r.require(r.sha(files[w.PLAN]) == args.plan_sha256, "independent exact plan pin mismatch")
    plan = r.decode_artifact(files[w.PLAN])
    for field in ("owner_sha256", "migration_database_sha256", "runtime_database_sha256"):
        r.digest(getattr(args, field), "independent " + field)
        r.require(plan[field] == getattr(args, field), "independent plan identity mismatch")
    files[WORKSPACE_MANIFEST] = raw
    return files, plan


def validate_db(raw, role, plan):
    r.require(role in {"migration", "runtime"}, "explicit selected database role")
    value = r.decode_artifact(raw)
    expected = {"database_sha256": plan[role + "_database_sha256"],
                "source": MIGRATION if role == "migration" else RUNTIME,
                "independent_verification_required": True}
    setup.exact_identity(value, expected)


def validate_preflight(raw, files, plan):
    _, _, execution = w.selected(files[w.SELECTION], plan["source_sha256"])
    args = argparse.Namespace(
        action="check-runtime", product=r.PRODUCT, owner_sha256=plan["owner_sha256"],
        plan_sha256=r.sha(files[w.PLAN]), runtime_database_sha256=plan["runtime_database_sha256"],
        migration_database_sha256=None, receipt_sha256=r.sha(raw), receipt_missing=False,
        observed_exit_code=0, **execution)
    result = setup.summarize(args, files[w.PLAN], raw)
    r.require(result["local_evidence_status"] == "local_consistent" and
              result["local_outcome"] == "local_runtime_preflight_report" and
              type(result["observed_idle_epoch_as_reported"]) is int and
              result["observed_idle_epoch_as_reported"] == 0,
              "fresh epoch-zero read-only preflight required")
    return result


def summarize(files, plan, args):
    r.require(set(files) == OUTPUTS, "setup check inventory")
    for role in ("migration", "runtime"):
        validate_db(files[RECEIPTS[role]], role, plan)
    result = validate_preflight(files[RECEIPTS["check-runtime"]], files, plan)
    return {
        "version": VERSION, "product": r.PRODUCT,
        "workspace_sha256": args.workspace_sha256, "binary_sha256": args.binary_sha256,
        "selection_sha256": args.selection_sha256, "source_sha256": args.source_sha256,
        "plan_sha256": args.plan_sha256,
        "owner_sha256": plan["owner_sha256"], "schema": plan["schema"],
        "migration_database_sha256": plan["migration_database_sha256"],
        "runtime_database_sha256": plan["runtime_database_sha256"],
        "execution_contract": result["execution_contract"], "market_source": result["market_source"],
        "files": {name: {"sha256": r.sha(data), "bytes": len(data)}
                  for name, data in sorted(files.items())},
        "migration_role_identity_as_reported_matches": True,
        "runtime_role_identity_as_reported_matches": True,
        "observed_idle_epoch_as_reported": 0,
        "local_runtime_preflight_consistent": True,
        "separately_authorized_demo_observation_required": True,
        "independent_operator_review_required": True,
        **dict.fromkeys(AUTHORITY, False),
    }


def selected_env(environ):
    r.require(not (native.PG_DEFAULTS & environ.keys()),
              "ambient PostgreSQL connection defaults refused; configure the selected role URLs")
    for name in (MIGRATION, RUNTIME):
        r.require(type(environ.get(name)) is str and bool(environ[name].strip()),
                  "both explicitly configured dedicated database URLs required")
    r.require(environ[MIGRATION] != environ[RUNTIME], "distinct dedicated database URLs required")
    return {name: environ[name] for name in {MIGRATION, RUNTIME} | native.TLS_ENV if name in environ}


def invoke(install, args, root, role, urls, plan, files):
    r.require(role in RECEIPTS, "read-only action required")
    if role == "check-runtime":
        _, _, execution = w.selected(files[w.SELECTION], plan["source_sha256"])
        action = ["check-runtime", str(root / w.CONFIG), *w.confirmations(plan, files[w.PLAN]),
                  *w.execution_flags(execution)]
    else:
        action = ["inspect-db", role]
    key = MIGRATION if role == "migration" else RUNTIME
    argv = [sys.executable, "-I", "-B", str(install / "run_futures_demo_native.py"),
            "--binary-sha256", args.binary_sha256, *action]
    # Explicitly isolate each connection, including the migration URL from
    # runtime checks, and strip exchange credentials, generic DB URLs,
    # proxy, loader and interpreter settings. No shell or PATH discovery.
    env = {"HOME": str(root), "PATH": "/nonexistent", "LC_ALL": "C",
           "RUST_BACKTRACE": "0", key: urls[key],
           **{name: urls[name] for name in native.TLS_ENV if name in urls}}
    try:
        with tempfile.TemporaryFile() as out, tempfile.TemporaryFile() as err:
            process = subprocess.run(argv, cwd=root, env=env, stdin=subprocess.DEVNULL,
                                     stdout=out, stderr=err, timeout=30, check=False)
            out.seek(0)
            err.seek(0)
            raw, errors = out.read(r.MAX_BYTES + 1), err.read(1)
        r.require(process.returncode == 0 and not errors and 0 < len(raw) <= r.MAX_BYTES,
                  "native read-only action refused: " + role)
        return raw
    except (OSError, subprocess.SubprocessError):
        raise r.Refusal("native read-only action unavailable or uncertain: " + role) from None


def capture(args, environ=None):
    r.require(args.confirm == "read-only-initial-runtime-check",
              "explicit nontrading database check confirmation required")
    files, plan = workspace_files(args.workspace, args)
    install = args.install.absolute()
    w.private_root(install)
    urls = selected_env(os.environ if environ is None else environ)
    root = args.output.absolute()
    os.mkdir(root, 0o700)
    for name, raw in files.items():
        w.write(root, name, raw)
    # The actual native actions consume only the newly retained config.
    # Failures stop immediately; no manifest or successful final receipt.
    for role, name in RECEIPTS.items():
        raw = invoke(install, args, root, role, urls, plan, files)
        if role == "check-runtime":
            validate_preflight(raw, files, plan)
        else:
            validate_db(raw, role, plan)
        w.write(root, name, raw)
        files[name] = raw
    # Re-select every retained member, including the configuration, before
    # publishing a completion marker. Never adopt changed native output.
    r.require(set(os.listdir(root)) == OUTPUTS, "setup check inventory changed")
    for name, raw in files.items():
        r.require(w.read(root, name, r.sha(raw)) == raw, "setup check member changed")
    value = summarize(files, plan, args)
    encoded = w.encoded(value)
    w.write(root, MANIFEST, encoded)
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    return {**value, "manifest_sha256": r.sha(encoded)}


def verify(args):
    root = args.bundle
    w.private_root(root)
    r.require(set(os.listdir(root)) == OUTPUTS | {MANIFEST}, "setup check inventory")
    raw = w.read(root, MANIFEST, args.manifest_sha256)
    saved = r.decode_artifact(raw)
    r.require(type(saved) is dict and type(saved.get("files")) is dict and
              set(saved["files"]) == OUTPUTS, "setup manifest members")
    files, plan = workspace_files(root, args, copied=True)
    for name in RECEIPTS.values():
        record = saved["files"][name]
        r.keys(record, {"sha256", "bytes"}, "setup receipt record")
        files[name] = w.read(root, name, record["sha256"])
    value = summarize(files, plan, args)
    r.require(raw == w.encoded(value), "setup manifest mismatch")
    r.require(set(os.listdir(root)) == OUTPUTS | {MANIFEST}, "setup check inventory changed")
    return {**value, "manifest_sha256": args.manifest_sha256}


def parser():
    p = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    sub = p.add_subparsers(dest="action", required=True)
    create = sub.add_parser("check", allow_abbrev=False)
    create.add_argument("--workspace", required=True, type=Path)
    create.add_argument("--install", required=True, type=Path)
    create.add_argument("--output", required=True, type=Path)
    create.add_argument("--confirm", required=True)
    review = sub.add_parser("verify", allow_abbrev=False)
    review.add_argument("--bundle", required=True, type=Path)
    review.add_argument("--manifest-sha256", required=True)
    for action in (create, review):
        for name in ("workspace-sha256", "binary-sha256", "selection-sha256", "source-sha256",
                     "plan-sha256", "owner-sha256", "migration-database-sha256",
                     "runtime-database-sha256"):
            action.add_argument("--" + name, required=True)
    return p


def main():
    args = parser().parse_args()
    try:
        value = capture(args) if args.action == "check" else verify(args)
    except (r.Refusal, OSError, ValueError, KeyError, TypeError, RecursionError):
        # No original process stderr, credentials, paths or arbitrary
        # receipt text in diagnostics. Do not rerun after ambiguous exits.
        print("Futures demo native setup check refused; inspect original selection and database",
              file=sys.stderr)
        return 1
    print(json.dumps(value, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
