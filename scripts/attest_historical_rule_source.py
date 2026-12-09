#!/usr/bin/env python3
"""Offline, dual-role custody attestations of a selected historical Spot archive.

A collector signs the exact selected bytes and declared source/time. A distinct
reviewer recomputes the native modeled-rule comparison with a pinned verifier
and signs its exact output and the verified collector signature. Neither
signature authenticates the exchange, a clock, or the operators' independence.
"""
import argparse
from contextlib import ExitStack
import hashlib
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import tempfile

import canary_audit as audit
import recovery_review_signature as signature

require = audit.require
CAPTURE_DOMAIN = b"APEXES-HISTORICAL-SPOT-ARCHIVE-COLLECTOR-V1\n"
REVIEW_DOMAIN = b"APEXES-HISTORICAL-SPOT-ARCHIVE-REVIEWER-V1\n"
MAX_SELECTION = 257 * 1024
MAX_DECLARATION = 16 * 1024
MAX_RESPONSE = 16 * 1024 * 1024
MAX_RECEIPT = 4 * 1024 * 1024
MAX_VERIFIER = 1024 * 1024 * 1024
TIMES = ("declared_published_at", "declared_effective_from",
         "declared_effective_until_exclusive")
NEGATIVE_FLAGS = ("independent_external_source_authenticated",
                  "publication_time_authenticated",
                  "effective_interval_continuity_verified",
                  "full_venue_rules_verified", "event_coverage_verified",
                  "trading_authorization")
RECEIPT_FIELDS = {
    "schema_version", "kind", "archive_declaration_sha256", "response_sha256",
    "historical_rule_sha256", "source_id", "declared_capture_at", *TIMES,
    "archive_symbol_count", "selected_symbols", "selected_modeled_rules_match",
    *NEGATIVE_FLAGS,
}
DECLARATION_FIELDS = {
    "schema_version", "kind", "network", "endpoint", "source_id",
    "captured_at", *TIMES, "historical_rule_sha256", "response_sha256",
}


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def reference(value):
    require(type(value) is str and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:/-]{0,159}", value),
            "invalid custody reference")
    return value


def capture_message(statement):
    return CAPTURE_DOMAIN + audit.canonical(statement)


def review_message(statement):
    return REVIEW_DOMAIN + audit.canonical(statement)


def selected(stack, args):
    collector = audit.sha(args.collector_key_sha256)
    reviewer = audit.sha(args.reviewer_key_sha256)
    require(collector != reviewer, "collector and reviewer keys must differ")
    rule_pin = audit.sha(args.rule_sha256)
    def read(name, size):
        return stack.enter_context(audit.pinned_regular(
            getattr(args, name), size, getattr(args, name + "_sha256")))[0]
    selection = read("selection", MAX_SELECTION)
    declaration = read("declaration", MAX_DECLARATION)
    response = read("response", MAX_RESPONSE)
    record = audit.parse(declaration, MAX_DECLARATION)
    require(type(record) is dict and set(record) == DECLARATION_FIELDS,
            "unexpected archive declaration fields")
    require(type(record["schema_version"]) is int and record["schema_version"] == 1
            and record["kind"] == "binance_spot_archived_exchange_info"
            and record["network"] == "mainnet" and record["endpoint"] == "/api/v3/exchangeInfo",
            "unexpected declared archive product")
    require(record["historical_rule_sha256"] == rule_pin
            and record["response_sha256"] == digest(response),
            "declaration does not bind selected archive inputs")
    candidate = audit.parse(selection, MAX_SELECTION)
    require(type(candidate) is dict and candidate.get("expected_sha256") == rule_pin,
            "selection does not declare selected rule commitment")
    require(all(type(record[key]) is str and 0 < len(record[key]) <= 256
                for key in ("source_id", "captured_at", *TIMES)),
            "invalid declared source or timestamps")
    statement = {
        "schema_version": 1,
        "kind": "historical_spot_archive_custody_claim",
        "collector_key_sha256": collector,
        "reviewer_key_sha256": reviewer,
        "custody_reference": reference(args.custody_reference),
        "selection_sha256": digest(selection),
        "archive_declaration_sha256": digest(declaration),
        "response_sha256": digest(response),
        "historical_rule_sha256": rule_pin,
        "source_id": record["source_id"],
        "declared_capture_at": record["captured_at"],
        **{key: record[key] for key in TIMES},
        "selected_bytes_pinned": True,
        "native_rule_comparison_verified": False,
        **dict.fromkeys(NEGATIVE_FLAGS, False),
    }
    return statement, (selection, declaration, response)


def snapshot_verifier(path, expected, destination):
    """Stream the selected executable into a private directory before execution.

    A cargo-built executable can be hardlinked. Its exact bytes are pinned
    independently, unlike evidence files which must be singly linked.
    """
    expected = audit.sha(expected)
    path = Path(path).absolute()
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        before = os.fstat(fd)
        require(stat.S_ISREG(before.st_mode) and before.st_mode & 0o111
                and not before.st_mode & (stat.S_ISUID | stat.S_ISGID)
                and 0 < before.st_size <= MAX_VERIFIER,
                "invalid native verifier file")
        hashed = hashlib.sha256()
        count = 0
        with os.fdopen(fd, "rb", closefd=False) as source, destination.open("xb") as target:
            while chunk := source.read(1024 * 1024):
                count += len(chunk)
                require(count <= before.st_size, "native verifier grew during read")
                hashed.update(chunk)
                target.write(chunk)
        require(count == before.st_size and hashed.hexdigest() == expected,
                "native verifier digest or size mismatch")
        require(audit.file_identity(before) == audit.file_identity(os.fstat(fd))
                == audit.file_identity(path.lstat()), "native verifier identity changed")
        destination.chmod(0o500)
    finally:
        os.close(fd)


def native_review(args, capture, inputs):
    with tempfile.TemporaryDirectory(prefix="apexes-historical-source-") as temporary:
        root = Path(temporary)
        verifier = root / "native-verifier"
        snapshot_verifier(args.verifier, args.verifier_sha256, verifier)
        paths = [root / name for name in ("selection.json", "declaration.json", "response.json")]
        for path, raw in zip(paths, inputs):
            path.write_bytes(raw)
            path.chmod(0o400)
        # The trusted native verifier reads only these private copies, never
        # mutable candidate paths. Its stdout is bounded before decoding.
        output = root / "review.json"
        with output.open("xb") as stream:
            result = subprocess.run(
                [str(verifier), str(paths[0]), capture["historical_rule_sha256"],
                 str(paths[1]), capture["archive_declaration_sha256"], str(paths[2])],
                cwd=root, env={"PATH": os.defpath, "LC_ALL": "C"},
                stdin=subprocess.DEVNULL, stdout=stream, stderr=subprocess.DEVNULL,
                timeout=60, check=False)
        require(result.returncode == 0, "native historical rule comparison refused")
        with output.open("rb") as stream:
            raw = stream.read(MAX_RECEIPT + 1)
        receipt = audit.parse(raw, MAX_RECEIPT)
        return validate_receipt(capture, receipt)


def validate_receipt(capture, receipt):
    require(type(receipt) is dict and set(receipt) == RECEIPT_FIELDS,
            "unexpected native receipt fields")
    require(type(receipt["schema_version"]) is int and receipt["schema_version"] == 1
            and receipt["kind"] == "selected_historical_spot_rule_source_review",
            "unexpected native receipt type")
    for key in ("archive_declaration_sha256", "response_sha256",
                "historical_rule_sha256", "source_id", "declared_capture_at", *TIMES):
        require(receipt[key] == capture[key], "native receipt scope mismatch")
    require(receipt["selected_modeled_rules_match"] is True
            and all(receipt[key] is False for key in NEGATIVE_FLAGS),
            "native receipt does not preserve qualification boundaries")
    rows = receipt["selected_symbols"]
    count = receipt["archive_symbol_count"]
    require(type(rows) is list and type(count) is int and 0 < len(rows) <= count <= 20000,
            "invalid native receipt inventory")
    return receipt


def verify_role(stack, message, public, sig, pin):
    key = stack.enter_context(audit.pinned_regular(public, audit.MAX_PUBLIC_KEY))[0]
    raw = stack.enter_context(audit.pinned_regular(sig, audit.SIGNATURE_BYTES))[0]
    proof = signature.verify_ed25519_signature(message, key, raw, pin)
    return {"key_sha256": proof["reviewer_key_sha256"],
            "signature_sha256": proof["reviewer_signature_sha256"]}


def reviewer_statement(args, capture, receipt, collector):
    require(collector["key_sha256"] == capture["collector_key_sha256"],
            "unexpected collector key")
    return {
        "schema_version": 1,
        "kind": "historical_spot_archive_native_review_claim",
        "collector_key_sha256": capture["collector_key_sha256"],
        "reviewer_key_sha256": capture["reviewer_key_sha256"],
        "collector_message_sha256": digest(capture_message(capture)),
        "collector_signature_sha256": audit.sha(collector["signature_sha256"]),
        "verifier_sha256": audit.sha(args.verifier_sha256),
        "native_receipt_sha256": digest(audit.canonical(receipt)),
        "native_rule_comparison_verified": True,
        **{key: capture[key] for key in ("selection_sha256", "archive_declaration_sha256",
                                        "response_sha256", "historical_rule_sha256")},
        "collector_signature_verified": True,
        **dict.fromkeys(NEGATIVE_FLAGS, False),
    }


def prepare_capture(args):
    with ExitStack() as stack:
        capture, _ = selected(stack, args)
        message = capture_message(capture)
    audit.write_exclusive(args.output, message)
    return {"statement": capture, "message_sha256": digest(message),
            "collector_signature_verified": False, "reviewer_signature_verified": False}


def replay(args, stack):
    capture, inputs = selected(stack, args)
    collector = verify_role(stack, capture_message(capture), args.collector_public_key,
                            args.collector_signature, capture["collector_key_sha256"])
    receipt = native_review(args, capture, inputs)
    statement = reviewer_statement(args, capture, receipt, collector)
    return capture, collector, receipt, statement


def prepare_review(args):
    with ExitStack() as stack:
        _, _, _, statement = replay(args, stack)
        message = review_message(statement)
    audit.write_exclusive(args.output, message)
    return {"statement": statement, "message_sha256": digest(message),
            "collector_signature_verified": True, "reviewer_signature_verified": False}


def verify(args):
    with ExitStack() as stack:
        capture, collector, receipt, statement = replay(args, stack)
        reviewer = verify_role(stack, review_message(statement), args.reviewer_public_key,
                               args.reviewer_signature, statement["reviewer_key_sha256"])
    result = {
        "schema_version": 1,
        "kind": "historical_spot_archive_dual_role_attestation",
        "collector_statement": capture,
        "reviewer_statement": statement,
        "native_receipt": receipt,
        "collector_proof": collector,
        "reviewer_proof": reviewer,
        "distinct_key_pins_verified": True,
        "collector_signature_verified": True,
        "reviewer_signature_verified": True,
        "native_rule_comparison_verified": True,
        "independent_operators_verified": False,
        "verifier_build_provenance_verified": False,
        **dict.fromkeys(NEGATIVE_FLAGS, False),
    }
    if args.output is not None:
        audit.write_exclusive(args.output, audit.canonical(result))
    return result


def parser():
    root = argparse.ArgumentParser(description=__doc__)
    commands = root.add_subparsers(dest="command", required=True)
    for name in ("prepare-capture", "prepare-review", "verify"):
        cmd = commands.add_parser(name)
        for field in ("selection", "declaration", "response"):
            cmd.add_argument("--" + field, type=Path, required=True)
            cmd.add_argument("--" + field + "-sha256", required=True)
        for field in ("rule-sha256", "collector-key-sha256", "reviewer-key-sha256",
                      "custody-reference"):
            cmd.add_argument("--" + field, required=True)
        cmd.add_argument("--output", type=Path, required=name != "verify")
        if name != "prepare-capture":
            for field in ("verifier", "collector-public-key", "collector-signature"):
                cmd.add_argument("--" + field, type=Path, required=True)
            cmd.add_argument("--verifier-sha256", required=True)
        if name == "verify":
            cmd.add_argument("--reviewer-public-key", type=Path, required=True)
            cmd.add_argument("--reviewer-signature", type=Path, required=True)
    return root


def main(argv=None):
    args = parser().parse_args(argv)
    try:
        result = {"prepare-capture": prepare_capture, "prepare-review": prepare_review,
                  "verify": verify}[args.command](args)
    except (ValueError, OSError, subprocess.SubprocessError, UnicodeError, RecursionError):
        print("Historical Spot archive custody attestation refused", file=sys.stderr)
        return 1
    sys.stdout.buffer.write(audit.canonical(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
