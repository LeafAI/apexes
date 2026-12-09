"""Synthetic key/custody tests plus optional actual native Rust CLI integration."""
import argparse
import copy
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import attest_historical_rule_source as att
import canary_audit as audit


def openssl(*args):
    return subprocess.check_output(["openssl", *map(str, args)], stderr=subprocess.DEVNULL)


def keypair(root, name):
    private = root / (name + ".key")
    public = root / (name + ".pub")
    openssl("genpkey", "-algorithm", "ED25519", "-out", private)
    openssl("pkey", "-in", private, "-pubout", "-out", public)
    der = openssl("pkey", "-pubin", "-in", public, "-outform", "DER")
    return private, public, att.digest(der)


def sign(key, message, destination):
    openssl("pkeyutl", "-sign", "-rawin", "-inkey", key, "-in", message,
            "-out", destination)


def write(path, data):
    path.write_bytes(audit.canonical(data))
    return path


class Campaign:
    def __init__(self, root, selection, declaration, response, rule_pin, verifier):
        self.root = root
        self.collector = keypair(root, "collector")
        self.reviewer = keypair(root, "reviewer")
        self.args = argparse.Namespace(
            selection=selection, selection_sha256=att.digest(selection.read_bytes()),
            declaration=declaration, declaration_sha256=att.digest(declaration.read_bytes()),
            response=response, response_sha256=att.digest(response.read_bytes()),
            rule_sha256=rule_pin, custody_reference="archive-custodian/fixture-1",
            collector_key_sha256=self.collector[2], reviewer_key_sha256=self.reviewer[2],
            collector_public_key=self.collector[1], reviewer_public_key=self.reviewer[1],
            collector_signature=root / "collector.sig", reviewer_signature=root / "reviewer.sig",
            verifier=verifier, verifier_sha256=file_digest(verifier), output=None)

    def collect(self):
        self.args.output = self.root / "collector.msg"
        result = att.prepare_capture(self.args)
        sign(self.collector[0], self.args.output, self.args.collector_signature)
        return result

    def review(self):
        self.args.output = self.root / "reviewer.msg"
        result = att.prepare_review(self.args)
        sign(self.reviewer[0], self.args.output, self.args.reviewer_signature)
        return result

    def verify(self):
        self.args.output = None
        return att.verify(self.args)


def file_digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def synthetic_inputs(root):
    response = write(root / "response.json", {"symbols": ["fixture-only"]})
    pin = "a" * 64
    selection = write(root / "selection.json", {"expected_sha256": pin})
    declaration = {
        "schema_version": 1, "kind": "binance_spot_archived_exchange_info",
        "network": "mainnet", "endpoint": "/api/v3/exchangeInfo", "source_id": "fixture",
        "captured_at": "2026-01-01T00:00:00Z",
        "declared_published_at": "2026-01-01T00:00:00Z",
        "declared_effective_from": "2026-01-01T00:00:00Z",
        "declared_effective_until_exclusive": "2026-01-02T00:00:00Z",
        "historical_rule_sha256": pin, "response_sha256": att.digest(response.read_bytes()),
    }
    declaration_path = write(root / "declaration.json", declaration)
    receipt = {
        "schema_version": 1, "kind": "selected_historical_spot_rule_source_review",
        "archive_declaration_sha256": att.digest(declaration_path.read_bytes()),
        "response_sha256": declaration["response_sha256"], "historical_rule_sha256": pin,
        "source_id": declaration["source_id"], "declared_capture_at": declaration["captured_at"],
        **{key: declaration[key] for key in att.TIMES},
        "archive_symbol_count": 1, "selected_symbols": [{"symbol": "BTCUSDT"}],
        "selected_modeled_rules_match": True, **dict.fromkeys(att.NEGATIVE_FLAGS, False),
    }
    return selection, declaration_path, response, pin, receipt


def stub(root, receipt, name="fixture-verifier"):
    path = root / name
    # This test double only exercises custody boundaries, not rule arithmetic.
    path.write_text("#!/usr/bin/env python3\n"
                    "import sys\n"
                    "from pathlib import Path\n"
                    "assert len(sys.argv) == 6\n"
                    "assert all(Path(sys.argv[i]).parent == Path.cwd() for i in (1, 3, 5))\n"
                    "print(" + repr(json.dumps(receipt)) + ")\n")
    path.chmod(0o700)
    return path


class AttestationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        selection, declaration, response, pin, self.receipt = synthetic_inputs(self.root)
        self.campaign = Campaign(self.root, selection, declaration, response, pin,
                                 stub(self.root, self.receipt))
        self.args = self.campaign.args

    def ready(self):
        self.campaign.collect()
        self.campaign.review()

    def test_real_signatures_replay_and_exclusive_private_output(self):
        collected = self.campaign.collect()
        self.assertFalse(collected["statement"]["native_rule_comparison_verified"])
        reviewed = self.campaign.review()
        self.assertTrue(reviewed["collector_signature_verified"])
        self.assertFalse(reviewed["reviewer_signature_verified"])
        result = self.campaign.verify()
        self.assertTrue(result["native_rule_comparison_verified"])
        self.assertTrue(result["distinct_key_pins_verified"])
        self.assertEqual(result["native_receipt"], self.receipt)
        for key in (*att.NEGATIVE_FLAGS, "independent_operators_verified",
                    "verifier_build_provenance_verified"):
            self.assertIs(result[key], False)
        self.args.output = self.root / "result.json"
        self.assertEqual(att.verify(self.args), result)
        self.assertEqual(self.args.output.read_bytes(), audit.canonical(result))
        self.assertEqual(self.args.output.stat().st_mode & 0o777, 0o600)
        with self.assertRaises(FileExistsError):
            att.verify(self.args)

    def test_distinct_keys_and_no_collector_reuse_as_reviewer(self):
        self.args.reviewer_key_sha256 = self.args.collector_key_sha256
        with self.assertRaises(ValueError):
            self.campaign.collect()
        self.args.reviewer_key_sha256 = self.campaign.reviewer[2]
        self.ready()
        self.args.reviewer_public_key = self.args.collector_public_key
        with self.assertRaises(ValueError):
            self.campaign.verify()

    def test_changed_custody_reference_invalidates_collector(self):
        self.ready()
        self.args.custody_reference = "different/archive"
        with self.assertRaises(ValueError):
            self.campaign.verify()

    def test_repin_changed_selection_or_response_cannot_reuse_signature(self):
        self.ready()
        original = self.args.selection.read_bytes()
        self.args.selection.write_bytes(original + b" ")
        self.args.selection_sha256 = att.digest(self.args.selection.read_bytes())
        with self.assertRaises(ValueError):
            self.campaign.verify()
        self.args.selection.write_bytes(original)
        self.args.selection_sha256 = att.digest(original)
        self.args.response.write_bytes(self.args.response.read_bytes() + b" ")
        self.args.response_sha256 = att.digest(self.args.response.read_bytes())
        declaration = json.loads(self.args.declaration.read_bytes())
        declaration["response_sha256"] = self.args.response_sha256
        write(self.args.declaration, declaration)
        self.args.declaration_sha256 = att.digest(self.args.declaration.read_bytes())
        with self.assertRaises(ValueError):
            self.campaign.verify()

    def test_repin_changed_verifier_cannot_reuse_reviewer_signature(self):
        self.ready()
        self.args.verifier.write_text(self.args.verifier.read_text() + "\n")
        with self.assertRaises(ValueError):
            self.campaign.verify()
        self.args.verifier_sha256 = file_digest(self.args.verifier)
        with self.assertRaises(ValueError):
            self.campaign.verify()

    def test_refuses_scope_flags_schema_and_empty_inventory(self):
        self.campaign.collect()
        for key, value in [("source_id", "other"), ("response_sha256", "0" * 64),
                           ("schema_version", True), ("selected_symbols", []),
                           ("archive_symbol_count", True), ("trading_authorization", True),
                           ("publication_time_authenticated", True),
                           ("selected_modeled_rules_match", False), ("extra", False)]:
            with self.subTest(key=key):
                changed = copy.deepcopy(self.receipt)
                changed[key] = value
                self.args.verifier = stub(self.root, changed)
                self.args.verifier_sha256 = file_digest(self.args.verifier)
                with self.assertRaises(ValueError):
                    self.campaign.review()
                self.assertFalse((self.root / "reviewer.msg").exists())

    def test_refuses_native_failure(self):
        self.campaign.collect()
        self.args.verifier.write_text("#!/bin/sh\nexit 1\n")
        self.args.verifier_sha256 = file_digest(self.args.verifier)
        with self.assertRaises(ValueError):
            self.campaign.review()

    def test_refuses_symlink_and_hardlinked_evidence(self):
        original = self.args.response
        symlink = self.root / "symlink.json"
        symlink.symlink_to(original)
        self.args.response = symlink
        with self.assertRaises(OSError):
            self.campaign.collect()
        self.args.response = original
        (self.root / "linked.json").hardlink_to(original)
        with self.assertRaises(ValueError):
            self.campaign.collect()

    def test_refuses_wrong_domain_and_changed_signature(self):
        self.ready()
        wrong = self.root / "wrong.msg"
        wrong.write_bytes(att.REVIEW_DOMAIN + b"{}")
        sign(self.campaign.collector[0], wrong, self.args.collector_signature)
        with self.assertRaises(ValueError):
            self.campaign.verify()
        sign(self.campaign.collector[0], self.root / "collector.msg", self.args.collector_signature)
        raw = self.args.reviewer_signature.read_bytes()
        self.args.reviewer_signature.write_bytes(bytes([raw[0] ^ 1]) + raw[1:])
        with self.assertRaises(ValueError):
            self.campaign.verify()

    def test_refuses_duplicate_declaration_even_with_new_pin(self):
        raw = self.args.declaration.read_bytes()
        self.args.declaration.write_bytes(b'{"schema_version":1,' + raw[1:])
        self.args.declaration_sha256 = att.digest(self.args.declaration.read_bytes())
        with self.assertRaises(ValueError):
            self.campaign.collect()

    def test_cli_refusal_never_emits_receipt(self):
        self.ready()
        args = self.args
        command = [sys.executable, "-B", str(Path(att.__file__)), "verify"]
        for name in ("selection", "selection_sha256", "declaration", "declaration_sha256",
                     "response", "response_sha256", "rule_sha256", "collector_key_sha256",
                     "reviewer_key_sha256", "custody_reference", "verifier", "verifier_sha256",
                     "collector_public_key", "collector_signature", "reviewer_public_key",
                     "reviewer_signature"):
            command.extend(["--" + name.replace("_", "-"), str(getattr(args, name))])
        good = subprocess.run(command, capture_output=True, check=True)
        self.assertTrue(json.loads(good.stdout)["reviewer_signature_verified"])
        self.args.reviewer_signature.write_bytes(b"x" * 64)
        bad = subprocess.run(command, capture_output=True, check=False)
        self.assertEqual(bad.returncode, 1)
        self.assertEqual(bad.stdout, b"")
        self.assertEqual(bad.stderr, b"Historical Spot archive custody attestation refused\n")


def native_campaign(selection, declaration, response, pin, verifier):
    """Called by the ignored Rust integration test with genuine native fixture bytes."""
    with tempfile.TemporaryDirectory() as directory:
        campaign = Campaign(Path(directory), Path(selection), Path(declaration),
                            Path(response), pin, Path(verifier))
        campaign.collect()
        campaign.review()
        result = campaign.verify()
        assert result["native_rule_comparison_verified"]
        assert result["reviewer_signature_verified"]
        assert result["native_receipt"]["selected_symbols"][0]["symbol"] == "BTCUSDT"
        assert not result["independent_external_source_authenticated"]
        assert not result["publication_time_authenticated"]
        # Corruption with fresh outer pins must not retain the old approval.
        campaign.args.response_sha256 = "0" * 64
        try:
            campaign.verify()
        except ValueError:
            pass
        else:
            raise AssertionError("invalid independent pin accepted")


if __name__ == "__main__":
    if len(sys.argv) == 7 and sys.argv[1] == "--native-fixture":
        native_campaign(*sys.argv[2:])
    else:
        unittest.main()
