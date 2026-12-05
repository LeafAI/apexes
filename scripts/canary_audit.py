#!/usr/bin/env python3
"""Export and verify signed, replayable snapshots of the local canary journal.

The snapshot is suitable for independent retention in an external immutable
store. This tool does not upload to that store, authenticate the operator who
created the journal, supervise a process, or authorize deployment.
"""
import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import subprocess
import shutil
import sys
import tempfile

import canary_release as policy

MAX_SNAPSHOT = 64 * 1024 * 1024
MAX_PUBLIC_KEY = 4096
SIGNATURE_BYTES = 64
SPKI_PREFIX = bytes.fromhex("302a300506032b6570032100")
CHAIN_DOMAIN = b"APEXES-CANARY-AUDIT-CHAIN-V1\n"
SIGNATURE_DOMAIN = b"APEXES-CANARY-AUDIT-SIGNATURE-V1\n"


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def sha(value):
    require(type(value) is str and re.fullmatch(r"[0-9a-f]{64}", value),
            "invalid SHA-256 digest")
    return value


def canonical(value):
    return (json.dumps(value, sort_keys=True, ensure_ascii=True,
                       separators=(",", ":"), allow_nan=False) + "\n").encode("ascii")


def parse(data, maximum=MAX_SNAPSHOT):
    require(0 < len(data) <= maximum, "metadata size outside bounds")

    def unique(pairs):
        result = {}
        for key, value in pairs:
            require(key not in result, "duplicate JSON key")
            result[key] = value
        return result

    def no_float(_):
        raise ValueError("noninteger JSON number")

    return json.loads(data.decode("utf-8"), object_pairs_hook=unique,
                      parse_float=no_float, parse_constant=no_float)


def file_identity(info):
    return (info.st_dev, info.st_ino, info.st_mode, info.st_nlink,
            info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def directory_identity(info):
    return (info.st_dev, info.st_ino, info.st_mode)


@contextmanager
def pinned_regular(path, maximum, expected_sha256=None):
    """Read a singly linked regular leaf without following its parent or leaf."""
    path = Path(path).absolute()
    parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        parent_before = file_identity(os.fstat(parent))
        leaf = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                       dir_fd=parent)
        try:
            before = os.fstat(leaf)
            require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1,
                    "expected singly linked regular file")
            require(0 < before.st_size <= maximum, "file size outside bounds")
            with os.fdopen(leaf, "rb", closefd=False) as stream:
                data = stream.read(maximum + 1)
            require(len(data) == before.st_size, "short or oversized read")
            after = file_identity(os.fstat(leaf))
            named = file_identity(os.stat(path.name, dir_fd=parent, follow_symlinks=False))
            require(file_identity(before) == after == named,
                    "file identity changed while reading")
            require(parent_before == file_identity(os.fstat(parent)) ==
                    file_identity(os.stat(path.parent, follow_symlinks=False)),
                    "file parent identity changed")
            if expected_sha256 is not None:
                require(hashlib.sha256(data).hexdigest() == sha(expected_sha256),
                        "file digest mismatch")
            try:
                yield data, before
            finally:
                require(file_identity(before) == file_identity(os.fstat(leaf)) ==
                        file_identity(os.stat(path.name, dir_fd=parent, follow_symlinks=False)),
                        "file identity changed during audit verification")
                require(parent_before == file_identity(os.fstat(parent)) ==
                        file_identity(os.stat(path.parent, follow_symlinks=False)),
                        "file parent identity changed during audit verification")
        finally:
            os.close(leaf)
    finally:
        os.close(parent)


@contextmanager
def pinned_database(path):
    path = Path(path).absolute()
    parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        parent_before = file_identity(os.fstat(parent))
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                     dir_fd=parent)
        try:
            before = os.fstat(fd)
            require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1,
                    "journal must be a singly linked regular file")
            require(before.st_size > 0, "journal is empty")
            try:
                yield path, before
            finally:
                require(file_identity(before) == file_identity(os.fstat(fd)) ==
                        file_identity(os.stat(path.name, dir_fd=parent, follow_symlinks=False)),
                        "journal identity changed during audit")
                require(parent_before == file_identity(os.fstat(parent)) ==
                        file_identity(os.stat(path.parent, follow_symlinks=False)),
                        "journal parent identity changed during audit")
        finally:
            os.close(fd)
    finally:
        os.close(parent)


def event_payload(sequence, operation, command, observed_at, state):
    return {"sequence": sequence, "operation": operation, "command": command,
            "observed_at": observed_at, "state": state}


def audit_snapshot(database, stable_release, captured_at):
    require(type(captured_at) is int and 1 <= captured_at <= 253402300799,
            "invalid capture timestamp")
    genesis = policy.canonical(policy.initial(policy.release(stable_release)))
    with pinned_database(database) as (path, identity):
        uri = path.as_uri() + "?mode=ro"
        db = sqlite3.connect(uri, uri=True, timeout=5)
        try:
            db.execute("PRAGMA query_only=ON")
            db.execute("PRAGMA trusted_schema=OFF")
            db.execute("BEGIN")
            policy.configure_connection(db)
            require(policy.validate_schema(db), "unexpected journal schema")
            genesis_rows = db.execute("SELECT singleton, state FROM genesis LIMIT 2").fetchall()
            require(genesis_rows == [(1, genesis)], "journal genesis mismatch")
            rows = db.execute(
                "SELECT sequence, operation, command, observed_at, state "
                "FROM events ORDER BY sequence LIMIT 10001"
            ).fetchall()
            require(len(rows) <= 10000, "journal event capacity exceeded")
            if rows and captured_at < rows[-1][3]:
                raise ValueError("capture timestamp precedes journal head")
            current = json.loads(genesis)
            previous = hashlib.sha256(CHAIN_DOMAIN + genesis.encode("utf-8")).hexdigest()
            events = []
            operations = set()
            aggregate = len(genesis.encode("utf-8"))
            from production_release_gate import unique_pairs

            for index, (sequence, operation, encoded, observed_at, retained) in enumerate(rows, 1):
                require(type(sequence) is int and sequence == index
                        and type(operation) is str and policy.IDENT.fullmatch(operation)
                        and operation not in operations,
                        "invalid journal sequence or operation")
                operations.add(operation)
                require(type(encoded) is str and type(retained) is str
                        and len(encoded.encode("utf-8")) <= 8192
                        and len(retained.encode("utf-8")) <= 8192,
                        "journal row outside bounds")
                require(type(observed_at) is int and 1 <= observed_at <= captured_at,
                        "invalid event timestamp")
                command = json.loads(encoded, object_pairs_hook=unique_pairs)
                require(policy.canonical(command) == encoded, "noncanonical journal command")
                current = policy.transition(current, command, observed_at)
                if "approval_verification" in command:
                    require(command["approval_verification"]["operation"] == operation,
                            "approval operation does not match journal event")
                require(policy.canonical(current) == retained, "journal replay mismatch")
                retained_state = json.loads(retained, object_pairs_hook=unique_pairs)
                payload = event_payload(sequence, operation, command, observed_at, retained_state)
                payload_bytes = canonical(payload)
                aggregate += len(payload_bytes)
                require(aggregate <= MAX_SNAPSHOT, "audit snapshot exceeds size bound")
                event_digest = hashlib.sha256(payload_bytes).hexdigest()
                chain = hashlib.sha256(bytes.fromhex(previous) + payload_bytes).hexdigest()
                events.append({**payload, "event_sha256": event_digest,
                               "chain_sha256": chain})
                previous = chain
            require(captured_at >= current["updated"], "capture timestamp precedes journal head")
            return {
                "schema_version": 1,
                "kind": "canary_journal_audit_snapshot",
                "captured_at": captured_at,
                "genesis": json.loads(genesis),
                "genesis_sha256": hashlib.sha256(genesis.encode()).hexdigest(),
                "event_count": len(events),
                "events": events,
                "chain_head_sha256": previous,
                "head_state": current,
                "head_generation": current["generation"],
                "source_identity": {
                    "device": identity.st_dev, "inode": identity.st_ino,
                    "size_bytes": identity.st_size, "mtime_ns": identity.st_mtime_ns,
                    "ctime_ns": identity.st_ctime_ns,
                },
                "external_durability_verified": False,
                "deployment_authorized": False,
            }
        finally:
            db.rollback()
            db.close()


def validate_snapshot(snapshot):
    require(type(snapshot) is dict and set(snapshot) == {
        "schema_version", "kind", "captured_at", "genesis", "genesis_sha256",
        "event_count", "events", "chain_head_sha256", "head_state",
        "head_generation", "source_identity", "external_durability_verified",
        "deployment_authorized",
    }, "unexpected audit snapshot schema")
    require(type(snapshot["schema_version"]) is int and snapshot["schema_version"] == 1
            and snapshot["kind"] == "canary_journal_audit_snapshot",
            "unsupported audit snapshot")
    captured_at = snapshot["captured_at"]
    require(type(captured_at) is int and 1 <= captured_at <= 253402300799,
            "invalid capture timestamp")
    genesis = snapshot["genesis"]
    require(type(genesis) is dict and set(genesis) == {
        "generation", "stable", "previous", "candidate", "basis_points", "started", "updated"
    }, "invalid audit genesis")
    require(genesis["generation"] == 0 and genesis["previous"] is None
            and genesis["candidate"] is None and genesis["basis_points"] == 0
            and genesis["started"] is None and genesis["updated"] == 0,
            "invalid audit genesis state")
    genesis_bytes = policy.canonical(policy.initial(policy.release(genesis["stable"]))).encode()
    require(hashlib.sha256(genesis_bytes).hexdigest() == sha(snapshot["genesis_sha256"])
            and policy.canonical(genesis) == genesis_bytes.decode(),
            "audit genesis digest mismatch")
    events = snapshot["events"]
    require(type(events) is list and len(events) <= 10000
            and type(snapshot["event_count"]) is int
            and snapshot["event_count"] == len(events), "invalid audit event count")
    state = json.loads(genesis_bytes)
    previous = hashlib.sha256(CHAIN_DOMAIN + genesis_bytes).hexdigest()
    operations = set()
    for index, event in enumerate(events, 1):
        require(type(event) is dict and set(event) == {
            "sequence", "operation", "command", "observed_at", "state",
            "event_sha256", "chain_sha256",
        }, "invalid audit event schema")
        require(type(event["sequence"]) is int and event["sequence"] == index
                and type(event["operation"]) is str
                and policy.IDENT.fullmatch(event["operation"])
                and event["operation"] not in operations, "invalid audit event identity")
        operations.add(event["operation"])
        require(type(event["observed_at"]) is int and 1 <= event["observed_at"] <= captured_at,
                "invalid audit event timestamp")
        command = event["command"]
        require(type(command) is dict, "invalid audit command")
        state = policy.transition(state, command, event["observed_at"])
        if "approval_verification" in command:
            require(command["approval_verification"]["operation"] == event["operation"],
                    "approval operation does not match audit event")
        require(state == event["state"], "audit replay state mismatch")
        payload = event_payload(index, event["operation"], command,
                                event["observed_at"], event["state"])
        payload_bytes = canonical(payload)
        require(hashlib.sha256(payload_bytes).hexdigest() == sha(event["event_sha256"]),
                "audit event digest mismatch")
        previous = hashlib.sha256(bytes.fromhex(previous) + payload_bytes).hexdigest()
        require(previous == sha(event["chain_sha256"]), "audit event chain mismatch")
    require(previous == sha(snapshot["chain_head_sha256"]), "audit chain head mismatch")
    require(type(snapshot["head_generation"]) is int
            and state == snapshot["head_state"]
            and snapshot["head_generation"] == state["generation"],
            "audit head state mismatch")
    identity = snapshot["source_identity"]
    require(type(identity) is dict and set(identity) == {
        "device", "inode", "size_bytes", "mtime_ns", "ctime_ns"
    } and all(type(value) is int and value >= 0 for value in identity.values()),
            "invalid source identity receipt")
    require(snapshot["external_durability_verified"] is False
            and snapshot["deployment_authorized"] is False,
            "audit snapshot cannot grant deployment authority")
    return snapshot


def signature_message(snapshot_sha256, captured_at):
    return (SIGNATURE_DOMAIN + sha(snapshot_sha256).encode() + b"\n"
            + str(captured_at).encode() + b"\n")


def verify_signature(message, public_key, signature_bytes, expected_key_sha256):
    expected = sha(expected_key_sha256)
    require(type(public_key) is bytes and 0 < len(public_key) <= MAX_PUBLIC_KEY,
            "reviewer public key size outside bounds")
    require(type(signature_bytes) is bytes and len(signature_bytes) == SIGNATURE_BYTES,
            "invalid Ed25519 signature size")
    openssl = shutil.which("openssl")
    require(openssl is not None, "OpenSSL is required for audit signature verification")
    parsed = subprocess.run([openssl, "pkey", "-pubin", "-inform", "PEM", "-outform", "DER"],
                            input=public_key, capture_output=True, timeout=5, check=False)
    require(parsed.returncode == 0, "reviewer public key refused")
    der = parsed.stdout
    require(len(der) == len(SPKI_PREFIX) + 32 and der.startswith(SPKI_PREFIX),
            "reviewer key must be Ed25519")
    key_sha256 = hashlib.sha256(der).hexdigest()
    require(key_sha256 == expected, "reviewer key fingerprint mismatch")
    with tempfile.TemporaryDirectory(prefix="apexes-canary-audit-") as temporary:
        root = Path(temporary)
        key_path, message_path, signature_path = (
            root / "reviewer.pem", root / "message.bin", root / "signature.bin")
        key_path.write_bytes(public_key)
        message_path.write_bytes(message)
        signature_path.write_bytes(signature_bytes)
        key_path.chmod(0o600)
        message_path.chmod(0o600)
        signature_path.chmod(0o600)
        result = subprocess.run(
            [openssl, "pkeyutl", "-verify", "-pubin", "-inkey", str(key_path),
             "-rawin", "-in", str(message_path), "-sigfile", str(signature_path)],
            cwd=root, env={"PATH": os.defpath, "LC_ALL": "C"},
            capture_output=True, timeout=5, check=False)
        require(result.returncode == 0, "reviewer signature verification failed")
    return {"reviewer_key_sha256": key_sha256,
            "reviewer_signature_sha256": hashlib.sha256(signature_bytes).hexdigest()}


def write_exclusive(path, data):
    path = Path(path).absolute()
    parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    created = False
    try:
        before = directory_identity(os.fstat(parent))
        fd = os.open(path.name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                     0o600, dir_fd=parent)
        created = True
        try:
            view = memoryview(data)
            while view:
                written = os.write(fd, view)
                require(written > 0, "short audit snapshot write")
                view = view[written:]
            os.fsync(fd)
        finally:
            os.close(fd)
        require(before == directory_identity(os.fstat(parent)) ==
                directory_identity(os.stat(path.parent, follow_symlinks=False)),
                "audit output parent changed")
        os.fsync(parent)
    except Exception:
        if created:
            try:
                os.unlink(path.name, dir_fd=parent)
            except OSError:
                pass
        raise
    finally:
        os.close(parent)


def export_command(args):
    stable = policy.read_document(args.genesis_release)
    snapshot = audit_snapshot(args.database, stable, args.captured_at)
    data = canonical(snapshot)
    require(len(data) <= MAX_SNAPSHOT, "audit snapshot exceeds size bound")
    write_exclusive(args.output, data)
    return {"snapshot_path": str(Path(args.output).absolute()),
            "snapshot_sha256": hashlib.sha256(data).hexdigest(),
            "event_count": snapshot["event_count"],
            "chain_head_sha256": snapshot["chain_head_sha256"],
            "external_durability_verified": False,
            "deployment_authorized": False}


def message_command(args):
    with pinned_regular(args.snapshot, MAX_SNAPSHOT, args.snapshot_sha256) as (data, _):
        snapshot = validate_snapshot(parse(data))
        message = signature_message(args.snapshot_sha256, snapshot["captured_at"])
    write_exclusive(args.output, message)
    return {"signature_message_path": str(Path(args.output).absolute()),
            "snapshot_sha256": args.snapshot_sha256,
            "captured_at": snapshot["captured_at"]}


def verify_command(args):
    with pinned_regular(args.snapshot, MAX_SNAPSHOT, args.snapshot_sha256) as (data, _):
        snapshot = validate_snapshot(parse(data))
        message = signature_message(args.snapshot_sha256, snapshot["captured_at"])
    with pinned_regular(args.public_key, MAX_PUBLIC_KEY) as (public_key, _):
        with pinned_regular(args.signature, SIGNATURE_BYTES) as (signed, _):
            approval = verify_signature(message, public_key, signed, args.reviewer_key_sha256)
    return {
        "schema_version": 1,
        "kind": "canary_journal_audit_verification",
        "snapshot_sha256": args.snapshot_sha256,
        "captured_at": snapshot["captured_at"],
        "event_count": snapshot["event_count"],
        "chain_head_sha256": snapshot["chain_head_sha256"],
        "head_generation": snapshot["head_generation"],
        "reviewer_authenticated": True,
        "reviewer_key_sha256": approval["reviewer_key_sha256"],
        "reviewer_signature_sha256": approval["reviewer_signature_sha256"],
        "audit_snapshot_verified": True,
        "external_durability_verified": False,
        "deployment_authorized": False,
        "production_qualified": False,
    }


def build_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    export = commands.add_parser("export", help="export one replay-verified journal snapshot")
    export.add_argument("--database", type=Path, required=True)
    export.add_argument("--genesis-release", type=Path, required=True)
    export.add_argument("--captured-at", type=int, required=True)
    export.add_argument("--output", type=Path, required=True)
    message = commands.add_parser("signature-message", help="prepare the exact reviewer signature message")
    message.add_argument("--snapshot", type=Path, required=True)
    message.add_argument("--snapshot-sha256", required=True)
    message.add_argument("--output", type=Path, required=True)
    verify = commands.add_parser("verify", help="verify a retained signed snapshot")
    verify.add_argument("--snapshot", type=Path, required=True)
    verify.add_argument("--snapshot-sha256", required=True)
    verify.add_argument("--public-key", type=Path, required=True)
    verify.add_argument("--reviewer-key-sha256", required=True)
    verify.add_argument("--signature", type=Path, required=True)
    return parser


def main(argv=None):
    args = build_parser().parse_args(argv)
    try:
        result = {"export": export_command, "signature-message": message_command,
                  "verify": verify_command}[args.action](args)
        print(json.dumps(result, sort_keys=True, indent=2))
        return 0
    except (OSError, ValueError, sqlite3.Error, subprocess.SubprocessError) as error:
        print(f"Canary audit refused: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
