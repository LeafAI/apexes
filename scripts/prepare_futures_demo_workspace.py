#!/usr/bin/env python3
"""Prepare a portable, private Futures demo rehearsal; never run live actions."""
import argparse
from decimal import Decimal
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import tempfile

import review_futures_demo_operator as r
import review_futures_demo_setup as setup

VERSION = "apexes-futures-demo-rehearsal-v1"
SELECTION = "selection.json"
SOURCE = "strategy.drift"
CONFIG = "demo.json"
PLAN = "plan.stdout"
PREPARE = "prepare.stdout"
MANIFEST = "manifest.json"
MEMBERS = {SELECTION, SOURCE, CONFIG, PLAN, PREPARE}
CONFIG_FIELDS = set("""
product parameters symbol leverage margin_mode minimum_available_usdt
max_order_notional_usdt max_position_notional_usdt fee_reserve_rate
credential_sha256 migration_database_sha256 runtime_database_sha256
""".split())
DECIMALS = {"minimum_available_usdt", "max_order_notional_usdt",
            "max_position_notional_usdt", "fee_reserve_rate"}
AUTHORITY = {"authenticated_demo_qualification_claimed", "strategy_execution_enabled",
             "ownership_release_authorized", "automatic_restart_allowed",
             "runtime_ownership_reserved", "database_state_independently_verified",
             "exchange_state_independently_verified"}


def encoded(value):
    return (json.dumps(value, sort_keys=True, indent=2) + "\n").encode("utf-8")


def canonical_decimal(value):
    number = r.exact_decimal(value, "selected exact decimal", canonical=False)
    result = format(number, "f")
    if "." in result:
        result = result.rstrip("0").rstrip(".")
    return "0" if number == 0 else result


def selected(raw, source_pin):
    r.digest(source_pin, "selected source digest")
    r.require(len(raw) <= 64 * 1024, "selection size")
    value = r.decode_artifact(raw)
    r.keys(value, {"plan", "execution"}, "selection fields")
    plan = value["plan"]
    r.keys(plan, CONFIG_FIELDS, "selected plan fields")
    r.require(plan["product"] == r.PRODUCT, "explicit demo product required")
    r.require(isinstance(plan["symbol"], str) and
              re.fullmatch(r"[A-Z0-9]{1,14}USDT", plan["symbol"]), "symbol")
    r.integer(plan["leverage"], 1, 5, "leverage")
    r.enum(plan["margin_mode"], {"cross", "isolated"}, "margin mode")
    for field in ("credential_sha256", "migration_database_sha256", "runtime_database_sha256"):
        r.digest(plan[field], field)
    r.require(plan["migration_database_sha256"] != plan["runtime_database_sha256"],
              "distinct database identities required")
    canon = {**plan}
    for field in DECIMALS:
        canon[field] = canonical_decimal(plan[field])
    minimum, order, position, fee = (Decimal(canon[k]) for k in (
        "minimum_available_usdt", "max_order_notional_usdt",
        "max_position_notional_usdt", "fee_reserve_rate"))
    r.require(minimum > 0 and 0 < order <= position <= 1000 and
              Decimal("0.01") <= fee <= Decimal("0.05"), "risk selection")
    params = plan["parameters"]
    r.require(type(params) is dict and len(params) <= 32, "parameters")
    canon["parameters"] = {}
    for name, parameter in params.items():
        r.require(re.fullmatch(r"[A-Za-z0-9_]{1,64}", name), "parameter name")
        canon["parameters"][name] = canonical_decimal(parameter)
    execution = value["execution"]
    r.keys(execution, set(setup.CONTRACT_ARGS), "explicit execution selection")
    r.contract(argparse.Namespace(**execution))
    # Do not normalize the original values in the generated config: retain
    # the operator-selected exact decimal strings. Compare canonical output.
    config = {**plan, "strategy_path": SOURCE, "source_sha256": source_pin}
    canon["source_sha256"] = source_pin
    return config, canon, execution


def verify_plan(raw, expected):
    plan = r.decode_artifact(raw)
    r.validate_plan(plan)
    for field, value in expected.items():
        r.require(type(plan[field]) is type(value) and plan[field] == value,
                  "plan differs from selection: " + field)
    return plan


def confirmations(plan, raw):
    return ["--confirm-product", r.PRODUCT,
            "--confirm-owner-sha256", plan["owner_sha256"],
            "--confirm-runtime-db-sha256", plan["runtime_database_sha256"],
            "--confirm-plan-sha256", r.sha(raw)]


def execution_flags(execution):
    flags = []
    for field in setup.CONTRACT_ARGS:
        if execution[field] is not None:
            flags.extend(["--" + field.replace("_", "-"), str(execution[field])])
    return flags


def verify_preparation(plan, plan_raw, raw, execution):
    args = argparse.Namespace(
        action="prepare-execute", product=r.PRODUCT,
        owner_sha256=plan["owner_sha256"], plan_sha256=r.sha(plan_raw),
        runtime_database_sha256=plan["runtime_database_sha256"],
        migration_database_sha256=None, receipt_sha256=r.sha(raw),
        receipt_missing=False, observed_exit_code=0, **execution)
    report = setup.summarize(args, plan_raw, raw)
    r.require(report["local_evidence_status"] == "local_consistent",
              "native offline preparation does not match selection")
    return report


def private_root(root):
    info = os.lstat(root)
    r.require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.geteuid() and
              info.st_mode & 0o077 == 0, "private rehearsal directory required")


def write(root, name, raw):
    fd = os.open(root / name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "wb") as stream:
        stream.write(raw)
        stream.flush()
        os.fchmod(stream.fileno(), 0o400)
        os.fsync(stream.fileno())


def read(root, name, pin):
    path = root / name
    info = os.lstat(path)
    r.require(stat.S_ISREG(info.st_mode) and info.st_mode & 0o277 == 0,
              "read-only rehearsal member required")
    return r.read_pinned_bytes(path, pin, private=True)


def invoke(install, binary_pin, root, action, flags):
    r.require(action in {"plan", "prepare-execute"}, "offline actions only")
    # Only the trusted staged launcher may execute the independently pinned
    # binary. Do not pass credentials, DB URLs, relay tokens, or user env.
    command = [sys.executable, "-B", str(install / "run_futures_demo_native.py"),
               "--binary-sha256", binary_pin, action, str(root / CONFIG), *flags]
    with tempfile.TemporaryFile() as out, tempfile.TemporaryFile() as err:
        process = subprocess.run(command, cwd=root, stdin=subprocess.DEVNULL,
                                 stdout=out, stderr=err, timeout=30, check=False,
                                 env={"HOME": str(root), "PATH": "/nonexistent",
                                      "RUST_BACKTRACE": "0", "LC_ALL": "C"})
        out.seek(0)
        err.seek(0)
        raw, errors = out.read(r.MAX_BYTES + 1), err.read(r.MAX_BYTES + 1)
    r.require(process.returncode == 0 and not errors and 0 < len(raw) <= r.MAX_BYTES,
              "native offline action failed: " + action)
    return raw


def validate_source(raw):
    r.require(0 < len(raw) <= r.MAX_BYTES, "Drift source size")
    try:
        raw.decode("utf-8")
    except UnicodeError:
        raise r.Refusal("invalid Drift UTF-8") from None


def manifest(files, binary_pin, selection_pin, source_pin):
    r.digest(binary_pin, "selected binary digest")
    r.require(set(files) == MEMBERS, "workspace membership")
    r.require(r.sha(files[SELECTION]) == selection_pin and r.sha(files[SOURCE]) == source_pin,
              "workspace selection or source differs")
    validate_source(files[SOURCE])
    config, canon, execution = selected(files[SELECTION], source_pin)
    r.require(files[CONFIG] == encoded(config), "generated config differs")
    plan = verify_plan(files[PLAN], canon)
    report = verify_preparation(plan, files[PLAN], files[PREPARE], execution)
    return {
        "workspace_version": VERSION, "product": r.PRODUCT,
        "selected_binary_sha256": binary_pin,
        "selected_input_sha256": selection_pin, "selected_source_sha256": source_pin,
        "files": {name: {"sha256": r.sha(raw), "bytes": len(raw)}
                  for name, raw in sorted(files.items())},
        "owner_sha256": plan["owner_sha256"],
        "runtime_database_sha256": plan["runtime_database_sha256"],
        "migration_database_sha256": plan["migration_database_sha256"],
        "execution_contract": report["execution_contract"],
        "market_source": report["market_source"],
        "offline_preparation_only": True,
        "independent_operator_review_required": True,
        **dict.fromkeys(AUTHORITY, False),
    }


def result(value, manifest_raw):
    return {**value, "manifest_sha256": r.sha(manifest_raw)}


def prepare(selection, selection_pin, source, source_pin, install, binary_pin, output):
    r.digest(binary_pin, "selected binary digest")
    selection_raw = r.read_pinned_bytes(selection, selection_pin)
    source_raw = r.read_pinned_bytes(source, source_pin)
    r.require(source.suffix == ".drift", "explicit Drift source required")
    validate_source(source_raw)
    config, canon, execution = selected(selection_raw, source_pin)
    # Resolve only the trusted install location, not an arbitrary executable.
    install = install.absolute()
    private_root(install)
    output = output.absolute()
    os.mkdir(output, 0o700)
    files = {SELECTION: selection_raw, SOURCE: source_raw, CONFIG: encoded(config)}
    for name, raw in files.items():
        write(output, name, raw)
    plan_raw = invoke(install, binary_pin, output, "plan", [])
    plan = verify_plan(plan_raw, canon)
    write(output, PLAN, plan_raw)
    files[PLAN] = plan_raw
    prep = invoke(install, binary_pin, output, "prepare-execute",
                  confirmations(plan, plan_raw) + execution_flags(execution))
    verify_preparation(plan, plan_raw, prep, execution)
    write(output, PREPARE, prep)
    files[PREPARE] = prep
    value = manifest(files, binary_pin, selection_pin, source_pin)
    raw = encoded(value)
    write(output, MANIFEST, raw)
    fd = os.open(output, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    return result(value, raw)


def verify(root, manifest_pin, selection_pin, source_pin, binary_pin):
    private_root(root)
    r.require(set(os.listdir(root)) == MEMBERS | {MANIFEST}, "workspace membership")
    raw = read(root, MANIFEST, manifest_pin)
    saved = r.decode_artifact(raw)
    r.require(type(saved) is dict and type(saved.get("files")) is dict and
              set(saved["files"]) == MEMBERS, "manifest members")
    files = {}
    for name in MEMBERS:
        entry = saved["files"][name]
        r.keys(entry, {"sha256", "bytes"}, "manifest member")
        files[name] = read(root, name, entry["sha256"])
    # Reconstruct all canonical fields rather than trust the manifest.
    value = manifest(files, binary_pin, selection_pin, source_pin)
    r.require(raw == encoded(value), "manifest mismatch")
    return result(value, raw)


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    actions = p.add_subparsers(dest="action", required=True)
    create = actions.add_parser("prepare")
    create.add_argument("--selection", type=Path, required=True)
    create.add_argument("--source", type=Path, required=True)
    create.add_argument("--install", type=Path, required=True)
    create.add_argument("--output", type=Path, required=True)
    check = actions.add_parser("verify")
    check.add_argument("--workspace", type=Path, required=True)
    check.add_argument("--manifest-sha256", required=True)
    for action in (create, check):
        action.add_argument("--selection-sha256", required=True)
        action.add_argument("--source-sha256", required=True)
        action.add_argument("--binary-sha256", required=True)
    return p


def main():
    args = parser().parse_args()
    try:
        if args.action == "prepare":
            value = prepare(args.selection, args.selection_sha256, args.source,
                            args.source_sha256, args.install, args.binary_sha256, args.output)
        else:
            value = verify(args.workspace, args.manifest_sha256, args.selection_sha256,
                           args.source_sha256, args.binary_sha256)
    except r.Refusal as exc:
        print("Futures demo workspace refused: " + str(exc), file=sys.stderr)
        return 1
    except (OSError, subprocess.SubprocessError):
        print("Futures demo workspace refused: filesystem or native process failure", file=sys.stderr)
        return 1
    print(json.dumps(value, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
