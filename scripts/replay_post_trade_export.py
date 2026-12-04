#!/usr/bin/env python3
"""Replay a selected capital journal before exporting or reviewing its report.

All inputs are local, explicitly selected bytes. The verifier executable is
trusted by the caller. No account, database or exchange service is accessed.
"""
import argparse
from contextlib import contextmanager
import os
from pathlib import Path
import resource
import stat
import subprocess
import sys
import tempfile

import report_export as export

MAX_SELECTION = 4096
MAX_EVIDENCE = 128 * 1024 * 1024
MAX_EXECUTABLE = 512 * 1024 * 1024
MAX_REPORT = export.MAX_BYTES
TIMEOUT = 120
require = export.require


def selected_bytes(path, digest, limit):
    expected = export.sha(digest)
    raw = export.read_bytes(path, limit)
    require(export.digest(raw) == expected, "selected input digest mismatch")
    return raw


def selection(raw):
    value = export.parse_json(raw)
    export.fields(value, {"account", "sequence", "journal_sha256"})
    export.token(value["account"])
    export.count(value["sequence"])
    export.sha(value["journal_sha256"])
    return value


def check_report(raw, selected):
    report = export.parse_json(raw)
    export.validate_report(report)
    export.validate_exceptions(report)
    require(all(report[key] == selected[key] for key in selected),
            "replayed report does not match journal selection")
    return report


def private_write(path, raw, mode=0o600):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, mode)
    try:
        with os.fdopen(fd, "wb", closefd=False) as stream:
            stream.write(raw)
        os.fchmod(fd, mode)
    finally:
        os.close(fd)


@contextmanager
def selected_executable(path, expected):
    # Use an isolated byte-for-byte copy rather than re-opening the source
    # executable after checking its digest. Preserve no source permissions.
    raw = selected_bytes(path, expected, MAX_EXECUTABLE)
    require(bool(os.stat(path, follow_symlinks=False).st_mode & stat.S_IXUSR),
            "selected verifier is not executable by owner")
    with tempfile.TemporaryDirectory(prefix="apexes-journal-replay-") as directory:
        root = Path(directory)
        binary = root / "verifier"
        private_write(binary, raw, 0o700)
        del raw
        yield root, binary
        require(export.digest(export.read_bytes(binary, MAX_EXECUTABLE)) == expected,
                "verifier copy changed")


def limit_output():
    # The command is a trusted executable, not sandboxed. This bounds its
    # regular output file; stderr is discarded rather than retained.
    resource.setrlimit(resource.RLIMIT_FSIZE, (MAX_REPORT, MAX_REPORT))


def replay(binary, binary_sha, selected_raw, evidence_raw):
    require(0 < len(selected_raw) <= MAX_SELECTION and 0 < len(evidence_raw) <= MAX_EVIDENCE,
            "replay input size outside bounds")
    selected = selection(selected_raw)
    with selected_executable(binary, binary_sha) as (root, executable):
        selected_path = root / "selected.json"
        evidence_path = root / "evidence.json"
        output = root / "report.json"
        private_write(selected_path, selected_raw)
        private_write(evidence_path, evidence_raw)
        fd = os.open(output, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "wb") as stream:
            result = subprocess.run(
                [str(executable), str(selected_path), str(evidence_path)],
                stdin=subprocess.DEVNULL, stdout=stream, stderr=subprocess.DEVNULL,
                cwd=root, timeout=TIMEOUT, check=False, preexec_fn=limit_output,
                env={"PATH": os.defpath, "HOME": str(root), "LC_ALL": "C"},
            )
        require(result.returncode == 0, "offline journal verifier refused")
        require(export.read_bytes(selected_path, MAX_SELECTION, private=True) == selected_raw
                and export.read_bytes(evidence_path, MAX_EVIDENCE, private=True) == evidence_raw,
                "replay inputs changed")
        raw = export.read_bytes(output, MAX_REPORT, private=True)
        check_report(raw, selected)
        return raw


def load_inputs(*, selection_path, selection_sha, evidence_path, evidence_sha,
                policy_path, policy_sha):
    selected_raw = selected_bytes(selection_path, selection_sha, MAX_SELECTION)
    selected = selection(selected_raw)
    evidence_raw = selected_bytes(evidence_path, evidence_sha, MAX_EVIDENCE)
    policy_raw = selected_bytes(policy_path, policy_sha, export.MAX_BYTES)
    policy = export.parse_json(policy_raw)
    export.fields(policy, export.POLICY_FIELDS)
    require(all(policy[key] == selected[key] for key in selected),
            "policy does not match selected journal")
    export.sha(policy["source_sha256"])
    return selected_raw, evidence_raw, policy_raw, policy


def receipt(selected_raw, evidence_raw, policy_raw, binary_sha, payloads):
    selected = selection(selected_raw)
    return {
        "schema_version": 1, "kind": "replay_bound_internal_post_trade_export",
        "account": selected["account"], "sequence": selected["sequence"],
        "journal_sha256": selected["journal_sha256"],
        "selection_sha256": export.digest(selected_raw),
        "evidence_sha256": export.digest(evidence_raw),
        "verifier_sha256": export.sha(binary_sha),
        "report_sha256": export.digest(payloads["source.json"]),
        "policy_sha256": export.digest(policy_raw),
        "manifest_sha256": export.digest(payloads["manifest.json"]),
        "files": {name: {"bytes": len(raw), "sha256": export.digest(raw)}
                  for name, raw in sorted(payloads.items())},
        "offline_journal_reexecuted": True,
        "independent_source_provenance_verified": False,
        "external_exchange_reconciled": False,
        "regulatory_approval": False,
        "submission_authorized": False,
        "deployment_authorized": False,
    }


def run(action, destination, *, binary, binary_sha, selection_path, selection_sha,
        evidence_path, evidence_sha, policy_path, policy_sha):
    require(action in ("export", "verify"), "unsupported action")
    selected_raw, evidence_raw, policy_raw, policy = load_inputs(
        selection_path=selection_path, selection_sha=selection_sha,
        evidence_path=evidence_path, evidence_sha=evidence_sha,
        policy_path=policy_path, policy_sha=policy_sha)
    source = replay(binary, binary_sha, selected_raw, evidence_raw)
    # Policy must bind the exact Rust CLI output, not a semantically similar
    # or hand-edited report. Existing export schema and format are unchanged.
    expected_source = policy["source_sha256"]
    payloads = export.build(source, policy_raw, expected_source, policy_sha)
    if action == "export":
        export.export_bundle(destination, payloads)
    verified = export.verify_bundle(destination, expected_source, policy_sha)
    require(verified == payloads, "existing bundle differs from replay")
    return receipt(selected_raw, evidence_raw, policy_raw, binary_sha, verified)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("export", "verify"))
    parser.add_argument("--destination", type=Path, required=True)
    for name in ("binary", "selection", "evidence", "policy"):
        parser.add_argument("--" + name, type=Path, required=True)
        parser.add_argument("--" + name + "-sha256", required=True)
    args = parser.parse_args()
    try:
        result = run(args.action, args.destination, binary=args.binary,
                     binary_sha=args.binary_sha256, selection_path=args.selection,
                     selection_sha=args.selection_sha256, evidence_path=args.evidence,
                     evidence_sha=args.evidence_sha256, policy_path=args.policy,
                     policy_sha=args.policy_sha256)
    except (ValueError, OSError, TypeError, KeyError, ArithmeticError, RecursionError,
            subprocess.SubprocessError):
        print("Replay-bound internal export refused", file=sys.stderr)
        return 1
    sys.stdout.buffer.write(export.canonical(result))
    return 0


if __name__ == "__main__":
    sys.exit(main())
