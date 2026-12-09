#!/usr/bin/env python3
"""Disposable native PostgreSQL producer/signature/replay contract fixture.

Invoked by the private-cluster Rust integration test, not a production
qualification or an operator signing utility. No caller key is accepted.
"""
import argparse
import os
from pathlib import Path
import shutil
import subprocess
import sys

import attest_execution_export as attest
import canary_audit as audit
import replay_execution_export as replay
import review_execution_windows as windows
import review_execution_replay_bundle as bundle

ROOT = Path(__file__).resolve().parent
require = audit.require
FIXTURE_KIND = "native_signed_execution_replay_fixture"


def file_pin(path):
    return {"name": path.name, "sha256": attest.sha(path.read_bytes())}


def openssl(*args):
    return subprocess.run(
        ["openssl", *map(str, args)], stdin=subprocess.DEVNULL,
        capture_output=True, check=True, timeout=10,
    ).stdout


def command(script, args, code, environment):
    result = subprocess.run(
        [sys.executable, "-B", str(ROOT / script), *map(str, args)],
        env=environment, stdin=subprocess.DEVNULL, capture_output=True,
        timeout=140, check=False,
    )
    require(result.returncode == code, f"{script} unexpected exit status")
    if code == 1:
        require(not result.stdout and bool(result.stderr), "refusal emitted report or no diagnostic")
        return None
    return audit.parse(result.stdout, attest.MAX_REPORT)


def write_json(path, value):
    audit.write_exclusive(path, audit.canonical(value))


def verify_report_entry(root, entry, manifest, exporter, output, env, code):
    args = []
    for key in ("selection", "report"):
        pin = entry[key]
        args += ["--" + key, root / pin["name"], "--" + key + "-sha256", pin["sha256"]]
    args += ["--public-key", root / manifest["public_key"]["name"],
             "--signature", root / entry["signature"]["name"],
             "--signer-key-sha256", manifest["signer_key_sha256"],
             "--exporter", exporter, "--exporter-sha256", file_pin(exporter)["sha256"],
             "--output", output]
    value = command("replay_execution_export.py", args, code, env)
    if code == 1:
        require(not output.exists(), "refused replay published a receipt")
        return None
    require(value == audit.parse(output.read_bytes(), attest.MAX_REPORT)
            and value["typed_report_matched"] and value["signature_verified"]
            and value["selected_exporter_replay_matched"]
            and value["statement"]["reported_exit_code"] == code
            and value["statement"]["journal_sha256"] == manifest["journal_sha256"]
            and value["statement"]["database_identity_sha256"] == manifest["database_identity_sha256"]
            and value["statement"]["report_sha256"] == entry["report"]["sha256"]
            and value["replayed_report_sha256"] == entry["report"]["sha256"]
            and value["exact_report_bytes_matched"]
            and not value["exchange_reconciliation_verified"]
            and not value["regulatory_certification"],
            "native replay receipt does not bind selected report")
    return value


def verify_partition_replay(root, manifest, exporter, output, env, code):
    path = root / "manifest.json"
    result = command("replay_execution_partition.py", [
        "--manifest", path, "--manifest-sha256", file_pin(path)["sha256"],
        "--signer-key-sha256", manifest["signer_key_sha256"],
        "--database-identity-sha256", manifest["database_identity_sha256"],
        "--journal-sha256", manifest["journal_sha256"],
        "--exporter", exporter, "--exporter-sha256", file_pin(exporter)["sha256"],
        "--output", output,
    ], code, env)
    if code == 1:
        require(not output.exists(), "refused partition replay published a receipt")
        return None
    entries = [manifest["complete"], *manifest["windows"]]
    require(result == audit.parse(output.read_bytes(), attest.MAX_REPORT)
            and result["database_replayed"]
            and result["all_exact_report_bytes_matched"]
            and result["replayed_export_count"] == len(entries)
            and result["journal_sha256"] == manifest["journal_sha256"]
            and result["database_identity_sha256"] == manifest["database_identity_sha256"]
            and result["manifest_sha256"] == file_pin(path)["sha256"]
            and result["snapshot_reconciled"] == (code == 0)
            and not result["single_shared_database_transaction"]
            and not result["exchange_reconciliation_verified"]
            and not result["regulatory_certification"],
            "native partition replay receipt does not match selected snapshot")
    for index, (entry, row) in enumerate(zip(entries, result["exports"], strict=True)):
        require(row["index"] == index
                and row["reported_exit_code"] == code
                and row["typed_report_matched"]
                and row["report_sha256"] == row["replayed_report_sha256"] == entry["report"]["sha256"]
                and row["selection_sha256"] == entry["selection"]["sha256"]
                and row["signature_sha256"] == entry["signature"]["sha256"],
                "native partition replay member differs")
    return result


def signed_entry(root, name, selected, exporter, key, env, code):
    selection = root / (name + ".selection.json")
    report = root / (name + ".report.json")
    message = root / (name + ".message")
    signature = root / (name + ".sig")
    write_json(selection, selected)
    with replay.pinned_exporter(exporter, file_pin(exporter)["sha256"]) as fd:
        actual, raw = replay.bounded_export(fd, selection.read_bytes(), env)
    require(actual == code, "native producer did not match expected reconciliation status")
    audit.write_exclusive(report, raw)
    chosen = attest.validate_export(selection.read_bytes(), raw)
    require(chosen["reported_exit_code"] == code, "native report status mismatch")
    prepare = command("attest_execution_export.py", [
        "prepare", "--selection", selection, "--selection-sha256", file_pin(selection)["sha256"],
        "--report", report, "--report-sha256", file_pin(report)["sha256"],
        "--output", message,
    ], 0, env)
    require(prepare["statement"] == chosen and not prepare["signature_verified"],
            "signature preparation statement differs")
    openssl("pkeyutl", "-sign", "-inkey", key, "-rawin", "-in", message, "-out", signature)
    return {"selection": file_pin(selection), "report": file_pin(report),
            "signature": file_pin(signature)}


def signed_altered_report(root, original, key, manifest, exporter, env):
    """A genuine signature does not establish the selected database contents."""
    selection = root / original["selection"]["name"]
    actual = audit.parse((root / original["report"]["name"]).read_bytes(), attest.MAX_REPORT)
    value = actual["report"]["value"]
    # Preserve all identity, status and count fields accepted by the signer,
    # while changing an amount in the selected report.
    require("USDT" in value["fees_by_asset"], "fixture fee asset absent")
    value["fees_by_asset"]["USDT"] = "9.99"
    altered = root / "altered.report.json"
    message = root / "altered.message"
    signature = root / "altered.sig"
    write_json(altered, actual)
    statement = attest.validate_export(selection.read_bytes(), altered.read_bytes())
    audit.write_exclusive(message, attest.message(statement))
    openssl("pkeyutl", "-sign", "-inkey", key, "-rawin", "-in", message, "-out", signature)
    entry = {"selection": original["selection"], "report": file_pin(altered),
             "signature": file_pin(signature)}
    # Establish that the signature actually passes independent verification.
    verified = command("attest_execution_export.py", [
        "verify", "--selection", selection, "--selection-sha256", entry["selection"]["sha256"],
        "--report", altered, "--report-sha256", entry["report"]["sha256"],
        "--public-key", root / manifest["public_key"]["name"], "--signature", signature,
        "--signer-key-sha256", manifest["signer_key_sha256"],
    ], 0, env)
    require(verified["signature_verified"] and verified["statement"] == statement,
            "altered fixture did not have a valid signature")
    verify_report_entry(root, entry, manifest, exporter,
                        root / "refused-altered.json", env, 1)


def interval(first, last):
    return {"start_inclusive": first, "end_exclusive": last}


def fixture_windows(first, split, last):
    coverage = interval(first, last)
    start, end = attest.interval(coverage)
    middle = attest.timestamp(split)
    require(start < middle < end, "fixture partition boundary invalid")
    return coverage, [interval(first, split), interval(split, last)]


def fixture_copy(source, destination):
    # Cargo may hard-link the executable into its deps directory. Use a
    # separate private regular copy, preserving no source permissions.
    require(source.is_file() and source.stat().st_size <= replay.MAX_EXECUTABLE,
            "native exporter outside fixture bounds")
    with destination.open("xb") as stream, source.open("rb") as original:
        shutil.copyfileobj(original, stream)
    destination.chmod(0o500)
    with destination.open("rb") as stream:
        require(stream.read(4) == b"\x7fELF",
                "qualification requires a native Linux executable")


def inspect_partitions(root, entries, expected_order, expected_fill):
    reports = [audit.parse((root / e["report"]["name"]).read_bytes(),
                           attest.MAX_REPORT)["report"]["value"] for e in entries]
    before, after = reports
    require(before["created_order_ids"] == [expected_order]
            and before["fill_ids"] == [] and before["filled_order_ids"] == []
            and after["created_order_ids"] == []
            and after["fill_ids"] == [expected_fill]
            and after["filled_order_ids"] == [expected_order],
            "native half-open boundary assignment differs from fixture")


def capture(args, env):
    root = args.directory
    root.mkdir(mode=0o700)
    exporter = root / "native-exporter"
    fixture_copy(args.exporter, exporter)
    key = root / "disposable-private.pem"
    public = root / "public.pem"
    openssl("genpkey", "-algorithm", "ED25519", "-out", key)
    key.chmod(0o600)
    openssl("pkey", "-in", key, "-pubout", "-out", public)
    signer = attest.sha(openssl("pkey", "-pubin", "-in", public, "-outform", "DER"))
    coverage, partitions = fixture_windows(args.first, args.split, args.last)
    selected = {"schema_version": 1, "database_identity_sha256": audit.sha(args.identity),
                "expected_journal_sha256": audit.sha(args.journal)}
    code = args.expected_code
    entries = [signed_entry(root, "complete", selected, exporter, key, env, code)]
    for index, interval_value in enumerate(partitions):
        entries.append(signed_entry(root, f"window-{index}",
                                    selected | {"window": interval_value},
                                    exporter, key, env, code))
    manifest = {"schema_version": 1, "database_identity_sha256": args.identity,
                "journal_sha256": args.journal, "signer_key_sha256": signer,
                "public_key": file_pin(public), "coverage": coverage,
                "complete": entries[0], "windows": entries[1:]}
    signed_altered_report(root, entries[0], key, manifest, exporter, env)
    key.unlink()
    path = root / "manifest.json"
    write_json(path, manifest)
    partition_path = root / "partition-receipt.json"
    partition = command("review_execution_windows.py", [
        "--manifest", path, "--manifest-sha256", file_pin(path)["sha256"],
        "--output", partition_path,
    ], code, env)
    require(partition == audit.parse(partition_path.read_bytes(), attest.MAX_REPORT)
            and partition["partitioned_order_count"] == 1
            and partition["partitioned_fill_count"] == 1
            and partition["partitioned_refusal_count"] == 0
            and partition["native_amount_totals_matched"]
            and partition["snapshot_exception_count"] == (1 if code == 2 else 0)
            and partition["snapshot_reconciled"] == (code == 0),
            "native partition result differs from fixture")
    inspect_partitions(root, entries[1:], args.order_id, args.fill_id)
    verify_partition_replay(root, manifest, exporter, root / "partition-replay.json", env, code)
    # Independently retain the actual output bytes of the sealed native
    # exporter, then verify them with an offline process without a DB URL.
    bundle_path = root / "partition-replay.bundle"
    portable = command("replay_execution_partition.py", [
        "--manifest", path, "--manifest-sha256", file_pin(path)["sha256"],
        "--signer-key-sha256", signer, "--database-identity-sha256", args.identity,
        "--journal-sha256", args.journal, "--exporter", exporter,
        "--exporter-sha256", file_pin(exporter)["sha256"], "--bundle-output", bundle_path,
    ], code, env)
    require(portable == bundle.decode(bundle_path.read_bytes())[0]
            and portable == audit.parse((root / "partition-replay.json").read_bytes(), attest.MAX_REPORT),
            "native portable producer receipt differs")
    review_path = root / "partition-bundle-review.json"
    offline = command("review_execution_replay_bundle.py", [
        "--manifest", path, "--manifest-sha256", file_pin(path)["sha256"],
        "--bundle", bundle_path, "--bundle-sha256", file_pin(bundle_path)["sha256"],
        "--signer-key-sha256", signer, "--database-identity-sha256", args.identity,
        "--journal-sha256", args.journal, "--exporter-sha256", file_pin(exporter)["sha256"],
        "--output", review_path,
    ], code, {key: value for key, value in env.items() if key != replay.URL_ENV})
    require(offline == audit.parse(review_path.read_bytes(), attest.MAX_REPORT)
            and offline["exports"] == portable["exports"]
            and offline["retained_replay_report_preimages_verified"]
            and offline["all_exact_report_bytes_matched"]
            and offline["producer_receipt_reconstructed"]
            and not offline["database_replayed"]
            and not offline["exporter_execution_independently_verified"]
            and not offline["bundle_producer_identity_verified"],
            "native portable offline review differs")
    receipts = [verify_report_entry(root, entry, manifest, exporter,
                                   root / f"replay-{index}.json", env, code)
                for index, entry in enumerate(entries)]
    # The Rust fixture exercises genuine journal drift and role failures
    # separately against the original preserved signatures.
    result = {"schema_version": 1, "kind": FIXTURE_KIND,
              "replayed_exports": len(receipts),
              "partitioned_order_count": partition["partitioned_order_count"],
              "partitioned_fill_count": partition["partitioned_fill_count"],
              "reported_exit_code": code,
              "journal_sha256": args.journal,
              "manifest_sha256": file_pin(path)["sha256"],
              "native_exporter_sha256": file_pin(exporter)["sha256"],
              "database_replayed": True, "synthetic_fixture": True,
              "validly_signed_altered_report_refused": True,
              "external_venue_qualified": False}
    write_json(root / "fixture-receipt.json", result)
    return result


def refuse(args, env):
    root = args.directory
    manifest_path = root / "manifest.json"
    manifest = windows.manifest(manifest_path.read_bytes())
    fixture = audit.parse((root / "fixture-receipt.json").read_bytes(), attest.MAX_REPORT)
    require(fixture["manifest_sha256"] == file_pin(manifest_path)["sha256"]
            and fixture["native_exporter_sha256"] == file_pin(root / "native-exporter")["sha256"],
            "fixture inventory changed before refusal drill")
    entries = [manifest["complete"], *manifest["windows"]]
    for index, entry in enumerate(entries):
        verify_report_entry(root, entry, manifest, root / "native-exporter",
                            root / f"refused-{args.label}-{index}.json", env, 1)
    verify_partition_replay(root, manifest, root / "native-exporter",
                            root / f"refused-partition-{args.label}.json", env, 1)
    return {"kind": FIXTURE_KIND, "refusal": args.label, "refused_exports": len(entries)}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="phase", required=True)
    prepare = sub.add_parser("capture")
    prepare.add_argument("--directory", required=True, type=Path)
    prepare.add_argument("--exporter", required=True, type=Path)
    for key in ("identity", "journal", "first", "split", "last", "order-id", "fill-id"):
        prepare.add_argument("--" + key, required=True)
    prepare.add_argument("--expected-code", type=int, choices=(0, 2), required=True)
    reject = sub.add_parser("refuse")
    reject.add_argument("--directory", required=True, type=Path)
    reject.add_argument("--label", choices=("wrong-principal", "write-grant", "rls",
                                            "missing-grant", "journal-drift"), required=True)
    args = parser.parse_args(argv)
    try:
        env = replay.child_environment(os.environ)
        result = capture(args, env) if args.phase == "capture" else refuse(args, env)
    except (OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError):
        print("native signed replay fixture refused", file=sys.stderr)
        return 1
    sys.stdout.buffer.write(audit.canonical(result))
    return 0


if __name__ == "__main__":
    sys.exit(main())
