"""Offline Ed25519 reviewer approval primitives; no database or network."""
import hashlib
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import recovery_review_signature as approval


class ReviewSignatureTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.private = self.root / "reviewer-private.pem"
        self.public = self.root / "reviewer-public.pem"
        subprocess.run(["openssl", "genpkey", "-algorithm", "ED25519",
                        "-out", str(self.private)], check=True,
                       capture_output=True, timeout=5)
        subprocess.run(["openssl", "pkey", "-in", str(self.private),
                        "-pubout", "-out", str(self.public)], check=True,
                       capture_output=True, timeout=5)
        der = subprocess.run(["openssl", "pkey", "-pubin", "-in", str(self.public),
                              "-outform", "DER"], check=True, capture_output=True,
                             timeout=5).stdout
        self.key_sha = hashlib.sha256(der).hexdigest()
        self.message = b"APEXES-REVIEW-SIGNATURE-V1\nfixture\nreceipt\n"
        self.message_path = self.root / "message.bin"
        self.message_path.write_bytes(self.message)
        self.signature = self.root / "approval.sig"
        subprocess.run(["openssl", "pkeyutl", "-sign", "-inkey", str(self.private),
                        "-rawin", "-in", str(self.message_path), "-out", str(self.signature)],
                       check=True, capture_output=True, timeout=5)

    def verify(self, message=None, public=None, signature=None, fingerprint=None):
        with approval.pinned_bytes(public or self.public, approval.MAX_PUBLIC_KEY_BYTES) as key:
            with approval.pinned_bytes(signature or self.signature,
                                       approval.ED25519_SIGNATURE_BYTES) as sig:
                return approval.verify_ed25519_signature(
                    self.message if message is None else message, key, sig,
                    self.key_sha if fingerprint is None else fingerprint,
                )

    def test_valid_signature_returns_pinned_key_and_signature_digests(self):
        result = self.verify()
        self.assertEqual(result["reviewer_key_sha256"], self.key_sha)
        self.assertEqual(result["reviewer_signature_sha256"],
                         hashlib.sha256(self.signature.read_bytes()).hexdigest())

    def test_message_tampering_and_wrong_key_fingerprint_are_refused(self):
        with self.assertRaisesRegex(ValueError, "signature verification"):
            self.verify(message=self.message + b"tampered")
        with self.assertRaisesRegex(ValueError, "fingerprint"):
            self.verify(fingerprint="0" * 64)

    def test_only_ed25519_and_exact_signature_length_are_accepted(self):
        private = self.root / "rsa-private.pem"
        public = self.root / "rsa-public.pem"
        subprocess.run(["openssl", "genpkey", "-algorithm", "RSA", "-pkeyopt",
                        "rsa_keygen_bits:2048", "-out", str(private)],
                       check=True, capture_output=True, timeout=10)
        subprocess.run(["openssl", "pkey", "-in", str(private), "-pubout",
                        "-out", str(public)], check=True, capture_output=True, timeout=5)
        with self.assertRaisesRegex(ValueError, "must be Ed25519"):
            self.verify(public=public)
        short = self.root / "short.sig"
        short.write_bytes(b"x" * 63)
        with self.assertRaisesRegex(ValueError, "signature size"):
            self.verify(signature=short)

    def test_pinned_key_and_signature_refuse_symlinks_and_hardlinks(self):
        alias = self.root / "public-alias.pem"
        os.link(self.public, alias)
        with self.assertRaisesRegex(ValueError, "singly linked"):
            with approval.pinned_bytes(alias, approval.MAX_PUBLIC_KEY_BYTES):
                pass
        alias.unlink()
        alias.symlink_to(self.public)
        with self.assertRaises(OSError):
            with approval.pinned_bytes(alias, approval.MAX_PUBLIC_KEY_BYTES):
                pass

    def test_parent_replacement_during_read_is_refused(self):
        parent = self.root / "evidence"
        parent.mkdir()
        key = parent / "reviewer.pem"
        key.write_bytes(self.public.read_bytes())
        moved = self.root / "moved"
        original_open = approval.os.open
        original_fstat = approval.os.fstat
        parent_fd = None
        replaced = False
        key_bytes = key.read_bytes()

        def tracked_open(path, *args, **kwargs):
            nonlocal parent_fd
            fd = original_open(path, *args, **kwargs)
            if Path(path) == parent:
                parent_fd = fd
            return fd

        def replace(fd):
            nonlocal replaced
            info = original_fstat(fd)
            if fd == parent_fd and not replaced:
                replaced = True
                parent.rename(moved)
                parent.mkdir()
                (parent / "reviewer.pem").write_bytes(key_bytes)
            return info

        with patch.object(approval.os, "open", side_effect=tracked_open), \
                patch.object(approval.os, "fstat", side_effect=replace):
            with self.assertRaises(ValueError):
                with approval.pinned_bytes(key, approval.MAX_PUBLIC_KEY_BYTES):
                    pass

    def test_retention_message_is_domain_and_input_bound(self):
        first = approval.retention_review_message("a" * 64, "b" * 64, 100)
        self.assertEqual(first, (
            "APEXES-REVIEW-SIGNATURE-V1\npostgres_backup_retention\n"
            + "a" * 64 + "\n" + "b" * 64 + "\n100\n"
        ).encode())
        self.assertNotEqual(first, approval.retention_review_message("a" * 64, "c" * 64, 100))
        self.assertNotEqual(first, approval.retention_review_message("a" * 64, "b" * 64, 101))
        self.assertNotEqual(first, approval.recovery_objective_review_message(
            "a" * 64, "b" * 64, 100))
        with self.assertRaises(ValueError):
            approval.retention_review_message("bad", "b" * 64, 100)
        with self.assertRaises(ValueError):
            approval.retention_review_message("a" * 64, "b" * 64, True)

    def test_missing_openssl_and_invalid_public_key_fail_closed(self):
        with patch.object(approval.shutil, "which", return_value=None):
            with self.assertRaisesRegex(ValueError, "OpenSSL"):
                self.verify()
        with self.assertRaisesRegex(ValueError, "public key refused"):
            approval.verify_ed25519_signature(self.message, b"not a key", b"x" * 64,
                                              self.key_sha)


    def test_object_lock_review_message_has_separate_domain(self):
        message = approval.object_lock_review_message("a" * 64, "b" * 64, 123)
        self.assertIn(b"s3_object_lock_retention", message)
        self.assertNotEqual(
            message,
            approval.retention_review_message("a" * 64, "b" * 64, 123),
        )

if __name__ == "__main__":
    unittest.main()
