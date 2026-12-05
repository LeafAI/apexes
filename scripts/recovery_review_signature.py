#!/usr/bin/env python3
"""Pinned Ed25519 reviewer approvals for offline recovery evidence reviews."""
from contextlib import contextmanager
import hashlib
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import tempfile

MAX_PUBLIC_KEY_BYTES = 4096
ED25519_SIGNATURE_BYTES = 64
ED25519_SPKI_PREFIX = bytes.fromhex("302a300506032b6570032100")
REVIEW_DOMAINS = {"postgres_backup_retention", "postgres_recovery_objectives",
                 "s3_object_lock_retention"}


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def sha(value):
    require(type(value) is str and re.fullmatch(r"[0-9a-f]{64}", value),
            "invalid SHA-256 fingerprint")
    return value


def ident(value):
    require(type(value) is str and
            re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", value),
            "invalid evidence filename")
    return value


def file_identity(info):
    return (info.st_dev, info.st_ino, info.st_mode, info.st_nlink,
            info.st_size, info.st_mtime_ns, info.st_ctime_ns)


@contextmanager
def pinned_bytes(path, maximum, expected_sha256=None):
    """Read one regular, singly linked file without following its leaf path."""
    expected = sha(expected_sha256) if expected_sha256 is not None else None
    path = Path(path).absolute()
    parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        parent_before = file_identity(os.fstat(parent))
        leaf = os.open(ident(path.name), os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                       dir_fd=parent)
        try:
            before = os.fstat(leaf)
            require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1,
                    "expected singly linked regular evidence file")
            require(0 < before.st_size <= maximum, "evidence size outside bounds")
            with os.fdopen(leaf, "rb", closefd=False) as stream:
                data = stream.read(maximum + 1)
            require(len(data) == before.st_size, "evidence size changed")
            if expected is not None:
                require(hashlib.sha256(data).hexdigest() == expected,
                        "evidence digest mismatch")

            def check_identity():
                require(file_identity(before) == file_identity(os.fstat(leaf)) ==
                        file_identity(os.stat(path.name, dir_fd=parent, follow_symlinks=False)),
                        "evidence identity changed")
                require(parent_before == file_identity(os.fstat(parent)) ==
                        file_identity(path.parent.lstat()), "evidence parent changed")

            check_identity()
            yield data
            check_identity()
        finally:
            os.close(leaf)
    finally:
        os.close(parent)


def _write_private(path, data):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "wb", closefd=False) as stream:
            stream.write(data)
            stream.flush()
            os.fsync(fd)
    finally:
        os.close(fd)


def verify_ed25519_signature(message, public_key_bytes, signature_bytes,
                             expected_public_key_sha256):
    """Verify a domain-separated review message against a pinned DER SPKI digest."""
    expected = sha(expected_public_key_sha256)
    require(type(message) is bytes and 0 < len(message) <= 4 * 1024 * 1024,
            "review message size outside bounds")
    require(type(public_key_bytes) is bytes and
            0 < len(public_key_bytes) <= MAX_PUBLIC_KEY_BYTES,
            "reviewer public key size outside bounds")
    require(type(signature_bytes) is bytes and
            len(signature_bytes) == ED25519_SIGNATURE_BYTES,
            "invalid Ed25519 signature size")
    openssl = shutil.which("openssl")
    if openssl is None:
        raise ValueError("OpenSSL is required for reviewer signature verification")
    key_parse = subprocess.run(
        [openssl, "pkey", "-pubin", "-inform", "PEM", "-outform", "DER"],
        input=public_key_bytes, capture_output=True, timeout=5, check=False,
    )
    if key_parse.returncode != 0:
        raise ValueError("reviewer public key refused")
    der = key_parse.stdout
    if len(der) != len(ED25519_SPKI_PREFIX) + 32 or not der.startswith(ED25519_SPKI_PREFIX):
        raise ValueError("reviewer key must be Ed25519")
    key_digest = hashlib.sha256(der).hexdigest()
    if key_digest != expected:
        raise ValueError("reviewer key fingerprint mismatch")
    with tempfile.TemporaryDirectory(prefix="apexes-review-signature-") as directory:
        root = Path(directory)
        key_path, message_path, signature_path = (
            root / "reviewer.pem", root / "review-message.bin", root / "approval.sig"
        )
        _write_private(key_path, public_key_bytes)
        _write_private(message_path, message)
        _write_private(signature_path, signature_bytes)
        result = subprocess.run(
            [openssl, "pkeyutl", "-verify", "-pubin", "-inkey", str(key_path),
             "-rawin", "-in", str(message_path), "-sigfile", str(signature_path)],
            cwd=root, env={"PATH": os.defpath, "LC_ALL": "C"},
            capture_output=True, timeout=5, check=False,
        )
        if result.returncode != 0:
            raise ValueError("reviewer signature verification failed")
    return {
        "reviewer_key_sha256": key_digest,
        "reviewer_signature_sha256": hashlib.sha256(signature_bytes).hexdigest(),
    }


def review_message(domain, policy_sha256, evidence_sha256, as_of):
    """Bind an approval to one review kind, both pinned inputs and review time."""
    require(domain in REVIEW_DOMAINS, "unsupported reviewer approval domain")
    policy_digest = sha(policy_sha256)
    evidence_digest = sha(evidence_sha256)
    require(type(as_of) is int and 1 <= as_of <= 253402300799,
            "invalid review timestamp")
    return ("APEXES-REVIEW-SIGNATURE-V1\n" + domain + "\n"
            f"{policy_digest}\n{evidence_digest}\n{as_of}\n").encode("ascii")


def retention_review_message(policy_sha256, inventory_sha256, as_of):
    return review_message("postgres_backup_retention", policy_sha256,
                          inventory_sha256, as_of)


def recovery_objective_review_message(policy_sha256, receipt_sha256, as_of):
    return review_message("postgres_recovery_objectives", policy_sha256,
                          receipt_sha256, as_of)


def object_lock_review_message(policy_sha256, receipt_sha256, as_of):
    return review_message("s3_object_lock_retention", policy_sha256,
                          receipt_sha256, as_of)
