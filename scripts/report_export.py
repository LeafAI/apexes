#!/usr/bin/env python3
"""Offline internal post-trade export, never a regulatory filing or approval."""
import argparse
import csv
from decimal import Decimal, localcontext
import hashlib
import io
import json
import os
from pathlib import Path
import re
import stat
import sys
import uuid

MAX_BYTES = 16 * 1024 * 1024
MAX_OPS = 10_000
MAX_ASSETS = 1024
AMOUNTS = ("opening", "closing", "gross_spent", "gross_received", "fees")
COUNTS = ("unique_fills", "repeated_fills", "applied", "refused",
          "frozen_operations", "working_orders")
REPORT_FIELDS = set(AMOUNTS + COUNTS) | {
    "schema_version", "account", "sequence", "journal_sha256",
    "last_applied_reconciliation", "frozen", "exposure", "exceptions",
}
COMMANDS = {"reserve", "reserve_exposed", "reconcile", "fill", "request_cancel", "terminal"}
REFUSAL_REASONS = {
    "portfolio_policy_requires_exposed_reservation", "invalid_reservation",
    "insufficient_available_balance", "strategy_allocation_unavailable",
    "strategy_budget_exceeded", "missing_portfolio_policy", "invalid_exposure_limit",
    "reconciliation_requires_portfolio_policy", "empty_or_oversized_fill_batch",
    "unknown_order", "cancel_not_allowed", "terminal_evidence_mismatch",
    "exposure_limit_exceeded", "attribution_invariant_violation",
}


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def file_identity(info):
    return (info.st_dev, info.st_ino, info.st_mode, info.st_uid,
            info.st_nlink, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def read_bytes(path, limit=MAX_BYTES, *, dir_fd=None, private=False):
    # The caller protects ancestors; verify the actual opened leaf rather
    # than inspecting a path and then opening a potentially different file.
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                     dir_fd=dir_fd)
    except OSError as exc:
        raise ValueError("cannot open regular input file") from exc
    try:
        before = os.fstat(fd)
        require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1,
                "expected singly linked regular input file")
        if private:
            require(before.st_uid == os.geteuid() and stat.S_IMODE(before.st_mode) == 0o600,
                    "bundle file must be private and owned by caller")
        require(0 < before.st_size <= limit, "input size outside bounds")
        with os.fdopen(fd, "rb", closefd=False) as stream:
            data = stream.read(limit + 1)
        after = os.fstat(fd)
        require(len(data) == before.st_size and file_identity(before) == file_identity(after) ==
                file_identity(os.stat(path, dir_fd=dir_fd, follow_symlinks=False)),
                "input changed during read")
        return data
    finally:
        os.close(fd)


def unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, "duplicate JSON key")
        result[key] = value
    return result


def parse_json(data):
    def reject_number(_):
        raise ValueError("noninteger JSON number is not supported")
    return json.loads(data.decode("utf-8"), object_pairs_hook=unique_pairs,
                      parse_float=reject_number, parse_constant=reject_number)


def fields(value, expected):
    require(type(value) is dict and set(value) == expected, "unexpected schema fields")


def token(value):
    # ASCII identifiers beginning with alphanumerics are also safe CSV cells.
    require(type(value) is str and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}", value),
            "invalid identifier")
    return value


def sha(value):
    require(type(value) is str and re.fullmatch(r"[0-9a-f]{64}", value), "invalid SHA-256")
    return value


def count(value, maximum=MAX_OPS):
    require(type(value) is int and 0 <= value <= maximum, "invalid count")
    return value


def amount(value):
    # rust_decimal serde emits decimal strings. Reject floats, exponent,
    # negative balances, and coefficients outside the 96-bit/28-scale domain.
    require(type(value) is str and re.fullmatch(r"(0|[1-9][0-9]{0,28})(\.[0-9]{1,28})?", value),
            "invalid native decimal")
    require(int(value.replace(".", "")) <= 2**96 - 1, "decimal coefficient overflow")
    return Decimal(value)


def amount_maps(report):
    maps = {}
    assets = set()
    for name in AMOUNTS:
        values = report[name]
        require(type(values) is dict and len(values) <= MAX_ASSETS, "invalid asset map")
        maps[name] = {token(asset): amount(value) for asset, value in values.items()}
        assets.update(values)
    require(len(assets) <= MAX_ASSETS, "too many assets")
    with localcontext() as ctx:
        ctx.prec = 100
        for asset in assets:
            opening, closing, spent, received, fees = (
                maps[name].get(asset, Decimal(0)) for name in AMOUNTS)
            require(opening + received - spent - fees == closing, "native balances do not reconcile")
    return maps


def validate_report(report):
    fields(report, REPORT_FIELDS)
    require(type(report["schema_version"]) is int and report["schema_version"] in (1, 2),
            "unsupported report version")
    token(report["account"])
    sha(report["journal_sha256"])
    seq = count(report["sequence"])
    for name in COUNTS:
        count(report[name], seq)
    require(report["applied"] + report["refused"] + report["frozen_operations"] == seq,
            "operation counts do not reconcile")
    require(report["unique_fills"] + report["repeated_fills"] <= report["applied"],
            "invalid fill counts")
    require(type(report["frozen"]) is bool, "invalid frozen flag")
    reconciliation = report["last_applied_reconciliation"]
    if reconciliation is not None:
        require(0 < count(reconciliation, seq) and report["applied"] > 0,
                "invalid reconciliation sequence")
    # Exposure remains opaque in the retained source; never export a risk conclusion.
    require(report["exposure"] is None or type(report["exposure"]) is dict,
            "invalid exposure container")
    return amount_maps(report)


def validate_exceptions(report):
    exceptions = report["exceptions"]
    require(type(exceptions) is list and len(exceptions) ==
            report["refused"] + report["frozen_operations"], "exception count mismatch")
    seen = set()
    previous = 0
    refused = frozen = transitions = 0
    for entry in exceptions:
        expected = {"sequence", "operation", "command", "outcome", "newly_frozen"}
        if report["schema_version"] == 2:
            expected.add("refusal_reason")
        fields(entry, expected)
        seq = count(entry["sequence"], report["sequence"])
        require(seq > previous and seq != report["last_applied_reconciliation"],
                "exception order or reconciliation mismatch")
        previous = seq
        op = token(entry["operation"])
        require(str(uuid.UUID(op)) == op and op not in seen, "invalid or duplicate operation")
        seen.add(op)
        require(type(entry["command"]) is str and entry["command"] in COMMANDS,
                "unknown command")
        require(entry["outcome"] in ("refused", "frozen"), "invalid exception outcome")
        require(type(entry["newly_frozen"]) is bool, "invalid freeze marker")
        if report["schema_version"] == 2:
            reason = entry["refusal_reason"]
            if entry["outcome"] == "refused":
                require(type(reason) is str and reason in REFUSAL_REASONS,
                        "refused operation has no recognized reason code")
            else:
                require(reason is None, "frozen operation cannot claim a refusal reason")
        refused += entry["outcome"] == "refused"
        frozen += entry["outcome"] == "frozen"
        transitions += entry["newly_frozen"]
    require(refused == report["refused"] and frozen == report["frozen_operations"],
            "exception outcome counts mismatch")
    require(transitions <= 1 and (not transitions or report["frozen"]),
            "freeze transition inconsistent")


POLICY_FIELDS = {"schema_version", "policy_id", "jurisdiction", "review_reference",
                 "reviewer", "prepared_by", "account", "purpose", "scope",
                 "source_sha256", "journal_sha256", "sequence"}


def validate_policy(policy, report, source_hash):
    fields(policy, POLICY_FIELDS)
    require(type(policy["schema_version"]) is int and policy["schema_version"] == 1,
            "unsupported policy version")
    for name in ("policy_id", "jurisdiction", "review_reference", "reviewer",
                 "prepared_by", "account"):
        token(policy[name])
    require(policy["reviewer"] != policy["prepared_by"], "independent reviewer required")
    require(policy["purpose"] == "internal_review" and policy["scope"] == "genesis_to_head",
            "unsupported export purpose or scope")
    require(policy["account"] == report["account"] and
            count(policy["sequence"]) == report["sequence"] and
            sha(policy["source_sha256"]) == source_hash and
            sha(policy["journal_sha256"]) == report["journal_sha256"],
            "policy does not bind exact source")


def csv_bytes(header, rows):
    stream = io.StringIO(newline="")
    writer = csv.writer(stream, lineterminator="\n")
    writer.writerow(header)
    writer.writerows(rows)
    return stream.getvalue().encode("utf-8")


def canonical(value):
    return (json.dumps(value, sort_keys=True, ensure_ascii=True,
                       separators=(",", ":")) + "\n").encode("ascii")


def build(source, policy_raw, expected_source, expected_policy):
    require(digest(source) == sha(expected_source), "source digest mismatch")
    require(digest(policy_raw) == sha(expected_policy), "policy digest mismatch")
    report = parse_json(source)
    policy = parse_json(policy_raw)
    maps = validate_report(report)
    validate_exceptions(report)
    validate_policy(policy, report, expected_source)
    assets = sorted(set().union(*(values.keys() for values in maps.values())))
    balances = csv_bytes(("asset", *AMOUNTS), [
        (asset, *(format(maps[name].get(asset, Decimal(0)), "f") for name in AMOUNTS))
        for asset in assets
    ])
    exception_columns = ("sequence", "operation", "command", "outcome", "newly_frozen")
    exception_rows = [
        (entry["sequence"], entry["operation"], entry["command"], entry["outcome"],
         str(entry["newly_frozen"]).lower()) for entry in report["exceptions"]
    ]
    if report["schema_version"] == 2:
        exception_columns += ("refusal_reason",)
        exception_rows = [row + (entry["refusal_reason"] or "",)
                          for row, entry in zip(exception_rows, report["exceptions"])]
    exceptions = csv_bytes(exception_columns, exception_rows)
    summary = {
        "schema_version": 1, "kind": "internal_review_only",
        "account": report["account"], "sequence": report["sequence"],
        "journal_sha256": report["journal_sha256"], "source_sha256": expected_source,
        "policy_sha256": expected_policy,
        "jurisdiction": policy["jurisdiction"], "policy_id": policy["policy_id"],
        "review_reference": policy["review_reference"],
        "reviewer": policy["reviewer"], "prepared_by": policy["prepared_by"],
        "scope": "genesis_to_head", "frozen": report["frozen"],
        "last_applied_reconciliation": report["last_applied_reconciliation"],
        "exposure_retained_in_source_only": report["exposure"] is not None,
        "regulatory_approval": False, "submission_authorized": False,
        **{name: report[name] for name in COUNTS},
    }
    payloads = {
        "source.json": source, "policy.json": policy_raw,
        "balances.csv": balances, "exceptions.csv": exceptions,
        "summary.json": canonical(summary),
    }
    payloads["manifest.json"] = canonical({
        "schema_version": 1, "kind": "internal_review_only",
        "source_sha256": expected_source, "policy_sha256": expected_policy,
        "files": {name: {"sha256": digest(data), "bytes": len(data)}
                  for name, data in payloads.items()},
        "submission_authorized": False,
    })
    return payloads


def export_bundle(directory, payloads):
    directory = Path(directory)
    require(directory.name not in ("", ".", ".."), "invalid destination")
    require(set(payloads) == {"source.json", "policy.json", "balances.csv", "exceptions.csv", "summary.json", "manifest.json"},
            "unexpected export inventory")
    # Pin the parent and newly created directory. Never recursively remove a
    # name that might no longer refer to our own directory after an error.
    parent = os.open(directory.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.mkdir(directory.name, mode=0o700, dir_fd=parent)
        root = os.open(directory.name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
        try:
            initial = os.fstat(root)
            require(initial.st_uid == os.geteuid() and stat.S_IMODE(initial.st_mode) == 0o700,
                    "unsafe destination directory")
            def check_directory():
                held = os.fstat(root)
                named = os.stat(directory.name, dir_fd=parent, follow_symlinks=False)
                require(file_identity(held) == file_identity(named) and
                        (held.st_dev, held.st_ino) == (initial.st_dev, initial.st_ino) and
                        held.st_uid == os.geteuid() and stat.S_IMODE(held.st_mode) == 0o700,
                        "destination directory changed")
                held_parent = os.fstat(parent)
                named_parent = directory.parent.lstat()
                require((held_parent.st_dev, held_parent.st_ino) ==
                        (named_parent.st_dev, named_parent.st_ino),
                        "destination parent changed")
            check_directory()
            for name in sorted(set(payloads) - {"manifest.json"}) + ["manifest.json"]:
                check_directory()
                data = payloads[name]
                fd = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                             0o600, dir_fd=root)
                try:
                    with os.fdopen(fd, "wb", closefd=False) as stream:
                        stream.write(data)
                        stream.flush()
                    os.fsync(fd)
                    held = os.fstat(fd)
                    require(stat.S_ISREG(held.st_mode) and held.st_uid == os.geteuid() and
                            stat.S_IMODE(held.st_mode) == 0o600 and held.st_nlink == 1 and
                            held.st_size == len(data) and file_identity(held) ==
                            file_identity(os.stat(name, dir_fd=root, follow_symlinks=False)),
                            "destination file changed")
                finally:
                    os.close(fd)
            require(set(os.listdir(root)) == set(payloads), "destination inventory changed")
            for name, data in payloads.items():
                require(read_bytes(name, len(data), dir_fd=root, private=True) == data,
                        "published file content changed")
            require(set(os.listdir(root)) == set(payloads), "destination inventory changed")
            os.fsync(root)
            check_directory()
            os.fsync(parent)
            check_directory()
        finally:
            os.close(root)
    finally:
        os.close(parent)


def verify_bundle(directory, expected_source, expected_policy):
    try:
        fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except OSError as exc:
        raise ValueError("invalid bundle directory") from exc
    try:
        before = os.fstat(fd)
        require(before.st_uid == os.geteuid() and stat.S_IMODE(before.st_mode) == 0o700,
                "bundle directory must be private and owned by caller")
        payloads = build(read_bytes("source.json", dir_fd=fd, private=True),
                         read_bytes("policy.json", dir_fd=fd, private=True),
                         expected_source, expected_policy)
        require(set(os.listdir(fd)) == set(payloads), "bundle inventory mismatch")
        # Refuse a directory replaced at the original path, even if its
        # opened predecessor still contains the expected bytes.
        for name, data in payloads.items():
            require(read_bytes(name, len(data), dir_fd=fd, private=True) == data,
                    "bundle contents mismatch")
        require(set(os.listdir(fd)) == set(payloads) and
                file_identity(os.fstat(fd)) == file_identity(before),
                "bundle directory changed during verification")
        require(file_identity(os.stat(directory, follow_symlinks=False)) == file_identity(before),
                "bundle path changed during verification")
        return payloads
    finally:
        os.close(fd)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    for action in ("export", "verify"):
        command = sub.add_parser(action)
        command.add_argument("--directory", required=True, type=Path)
        command.add_argument("--source-sha256", required=True)
        command.add_argument("--policy-sha256", required=True)
        if action == "export":
            command.add_argument("--source", required=True, type=Path)
            command.add_argument("--policy", required=True, type=Path)
    args = parser.parse_args()
    try:
        if args.action == "export":
            payloads = build(read_bytes(args.source), read_bytes(args.policy),
                             args.source_sha256, args.policy_sha256)
            export_bundle(args.directory, payloads)
        else:
            payloads = verify_bundle(args.directory, args.source_sha256, args.policy_sha256)
    except (OSError, ValueError, TypeError, RecursionError, OverflowError):
        # Never echo paths, identifiers, input text or balances.
        print("Internal report export refused; verify inputs and private destination.", file=sys.stderr)
        return 2
    print(json.dumps({"manifest_sha256": digest(payloads["manifest.json"]),
                      "integrity_validated": True, "submission_authorized": False},
                     sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
