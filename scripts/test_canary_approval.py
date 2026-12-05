"""Independent cryptographic approval evidence and fail-closed policy tests."""
import copy
import hashlib
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import canary_approval as approval
import canary_audit as audit
import canary_release as policy


class ApprovalTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.database = self.root / "policy.db"
        self.stable = {"commit": "a" * 40, "artifact_sha256": "a" * 64,
                       "config_sha256": "b" * 64}
        self.candidate = {"commit": "c" * 40, "artifact_sha256": "c" * 64,
                          "config_sha256": "d" * 64}
        journal = policy.Journal(self.database, self.stable)
        journal.apply_intent("stage", {"kind": "stage", "actor": "alice",
                                      "release": self.candidate, "basis_points": 100}, 100)
        self.state = journal.read()
        self.command = {"kind": "promote", "generation": 1, "actor": "alice",
                        "reviewer": "bob", "health": {
                            "release_id": policy.identity(self.candidate),
                            "generation": 1, "start": 100, "end": 200,
                            "samples": 100, "errors": 0, "p99_ms": 50,
                            "feed_fresh": True, "reconciled": True, "shadow_only": True}}
        self.keys = {}
        self.registry = {"version": 1, "namespace": "shadow-eu", "identities": []}
        for name, role in (("alice", "actor"), ("bob", "reviewer")):
            private = self.root / (name + ".private")
            subprocess.run(["openssl", "genpkey", "-algorithm", "ED25519",
                            "-out", str(private)], check=True, capture_output=True)
            public = subprocess.check_output(["openssl", "pkey", "-in", str(private),
                                              "-pubout"])
            der = subprocess.check_output(["openssl", "pkey", "-in", str(private),
                                           "-pubout", "-outform", "DER"])
            self.keys[role] = (private, public)
            self.registry["identities"].append({"identity": name, "role": role,
                                                "key_sha256": hashlib.sha256(der).hexdigest()})
        self.pin = approval.digest(self.registry)
        self.statement = approval.prepare(self.state, self.registry, "promote",
                                          self.command, 200, 250)
        self.signatures = {role: self.sign(role, self.statement)
                           for role in ("actor", "reviewer")}

    def sign(self, role, statement, message_role=None):
        path = self.root / (role + ".msg")
        path.write_bytes(approval.message(statement, message_role or role))
        return subprocess.check_output(["openssl", "pkeyutl", "-sign", "-rawin",
                                        "-inkey", str(self.keys[role][0]),
                                        "-in", str(path)])

    def verify(self, **overrides):
        args = dict(statement=self.statement, state=self.state,
                    registry=self.registry, operation="promote",
                    expected_registry_sha256=self.pin, now=210,
                    actor_key=self.keys["actor"][1],
                    reviewer_key=self.keys["reviewer"][1],
                    actor_signature=self.signatures["actor"],
                    reviewer_signature=self.signatures["reviewer"])
        args.update(overrides)
        return approval.verify(**args)

    def test_verified_receipt_never_authorizes_or_mutates(self):
        result = self.verify()
        self.assertTrue(result["approval_verified"])
        self.assertFalse(result["deployment_authorized"])
        self.assertFalse(result["journal_mutated"])
        self.assertEqual(result["generation"], 1)
        self.assertEqual(result["statement_sha256"], approval.digest(self.statement))
        self.assertEqual(result["signatures"]["actor"]["identity"], "alice")
        self.assertEqual(result["signatures"]["reviewer"]["identity"], "bob")
        self.assertEqual(policy.Journal.inspect_existing(self.database, self.stable),
                         self.state)

    def test_each_role_has_separate_signature_domain(self):
        self.assertNotEqual(approval.message(self.statement, "actor"),
                            approval.message(self.statement, "reviewer"))
        with self.assertRaises(ValueError):
            approval.message(self.statement, "unknown")
        with self.assertRaises(ValueError):
            self.verify(actor_signature=self.sign("actor", self.statement, "reviewer"))

    def test_wrong_key_or_signature_refused(self):
        for changes in (
            {"actor_key": self.keys["reviewer"][1]},
            {"reviewer_key": self.keys["actor"][1]},
            {"actor_signature": self.signatures["reviewer"]},
            {"reviewer_signature": b"x" * 64},
            {"actor_signature": b"x" * 63},
            {"reviewer_signature": b"x" * 65},
        ):
            with self.subTest(changes=list(changes)):
                with self.assertRaises(ValueError):
                    self.verify(**changes)

    def test_statement_fields_cannot_be_changed(self):
        for name, value in (
            ("version", True), ("generation", True), ("namespace", "other"),
            ("registry_sha256", "0" * 64), ("operation", "other"),
            ("state_sha256", "0" * 64), ("decision_sha256", "0" * 64),
            ("issued_at", 201), ("expires_at", 251), ("extra", 1),
        ):
            with self.subTest(name=name):
                statement = dict(self.statement, **{name: value})
                with self.assertRaises(ValueError):
                    self.verify(statement=statement)

    def test_modified_health_even_if_still_acceptable_refused(self):
        command = copy.deepcopy(self.command)
        command["health"]["p99_ms"] = 51
        statement = approval.prepare(self.state, self.registry, "promote",
                                     command, 200, 250)
        with self.assertRaises(ValueError):
            self.verify(statement=statement)

    def test_expiry_and_not_yet_valid(self):
        for now in (199, 250, 251, True, 210.0):
            with self.subTest(now=now):
                with self.assertRaises(ValueError):
                    self.verify(now=now)
        self.assertTrue(self.verify(now=249)["approval_verified"])

    def test_freshness_rechecked_at_review(self):
        statement = approval.prepare(self.state, self.registry, "promote",
                                     self.command, 200, 300)
        with self.assertRaisesRegex(ValueError, "health"):
            self.verify(statement=statement, now=261,
                        actor_signature=self.sign("actor", statement),
                        reviewer_signature=self.sign("reviewer", statement))

    def test_stale_generation_or_changed_policy_refused(self):
        for state in (dict(self.state, generation=2), dict(self.state, basis_points=200)):
            with self.subTest(state=state):
                with self.assertRaises(ValueError):
                    self.verify(state=state)
        with self.assertRaises(ValueError):
            self.verify(operation="another-operation")

    def test_registry_pin_and_namespace(self):
        registry = dict(self.registry, namespace="other")
        with self.assertRaisesRegex(ValueError, "registry digest"):
            self.verify(registry=registry)
        with self.assertRaises(ValueError):
            self.verify(registry=registry, expected_registry_sha256=approval.digest(registry))

    def test_duplicate_identity_or_key_refused(self):
        for field in ("identity", "key_sha256"):
            registry = copy.deepcopy(self.registry)
            registry["identities"][1][field] = registry["identities"][0][field]
            with self.assertRaisesRegex(ValueError, "duplicate"):
                approval.trust_registry(registry)

    def test_invalid_registry_fields_and_roles(self):
        for changed in (
            dict(self.registry, version=True),
            dict(self.registry, namespace="../escape"),
            dict(self.registry, identities=[]),
            dict(self.registry, identities=self.registry["identities"] * 33),
            dict(self.registry, extra=1),
        ):
            with self.assertRaises(ValueError):
                approval.trust_registry(changed)
        registry = copy.deepcopy(self.registry)
        registry["identities"][1]["role"] = "actor"
        with self.assertRaises(ValueError):
            approval.trust_registry(registry)

    def test_roles_cannot_be_swapped(self):
        with self.assertRaisesRegex(ValueError, "role"):
            approval.prepare(self.state, self.registry, "promote",
                             dict(self.command, actor="bob", reviewer="alice"), 200, 250)

    def test_invalid_lifetimes(self):
        for issued, expires in ((99, 250), (200, 200), (200, 501), (True, 250)):
            with self.assertRaises(ValueError):
                approval.prepare(self.state, self.registry, "promote",
                                 self.command, issued, expires)

    def test_only_reviewable_actions_and_no_forged_receipts(self):
        for command in (dict(self.command, kind="stage"),
                        dict(self.command, artifact_verification={})):
            with self.assertRaises(ValueError):
                approval.prepare(self.state, self.registry, "promote", command, 200, 250)

    def test_rollback_binds_exact_target(self):
        command = {"kind": "rollback", "generation": 1, "actor": "alice",
                   "reviewer": "bob", "target": self.stable}
        statement = approval.prepare(self.state, self.registry, "abort", command, 200, 250)
        result = self.verify(statement=statement, operation="abort",
                             actor_signature=self.sign("actor", statement),
                             reviewer_signature=self.sign("reviewer", statement))
        self.assertTrue(result["approval_verified"])
        with self.assertRaises(ValueError):
            approval.prepare(self.state, self.registry, "abort",
                             dict(command, target=self.candidate), 200, 250)

    def write_document(self, name, value):
        path = self.root / name
        path.write_bytes(audit.canonical(value))
        return str(path)

    def cli_args(self):
        registry = self.write_document("registry.json", self.registry)
        genesis = self.write_document("genesis.json", self.stable)
        statement = self.write_document("statement.json", self.statement)
        args = ["--registry", registry, "--registry-sha256", self.pin,
                "verify", "--database", str(self.database), "--genesis-release", genesis,
                "--operation", "promote", "--statement", statement]
        for role in ("actor", "reviewer"):
            key = self.root / (role + ".pub")
            key.write_bytes(self.keys[role][1])
            sig = self.root / (role + ".sig")
            sig.write_bytes(self.signatures[role])
            args += ["--" + role + "-key", str(key),
                     "--" + role + "-signature", str(sig)]
        return approval.build_parser().parse_args(args)

    def test_cli_verifies_and_checks_policy_twice(self):
        args = self.cli_args()
        self.assertTrue(approval.execute(args, now=210)["approval_verified"])
        with patch.object(approval, "existing_state",
                          side_effect=[self.state, dict(self.state, generation=2)]):
            with self.assertRaisesRegex(ValueError, "policy changed"):
                approval.execute(args, now=210)

    def test_cli_rejects_symlinks_and_missing_database(self):
        args = self.cli_args()
        original = args.actor_key
        args.actor_key = self.root / "alias"
        args.actor_key.symlink_to(original)
        with self.assertRaises(OSError):
            approval.execute(args, now=210)
        args.actor_key = original
        args.database = self.root / "missing.db"
        with self.assertRaises(Exception):
            approval.execute(args, now=210)
        self.assertFalse(args.database.exists())

    def test_cli_rejects_duplicate_json_keys(self):
        args = self.cli_args()
        args.statement.write_bytes(b'{"version":1,"version":1}')
        with self.assertRaisesRegex(ValueError, "duplicate"):
            approval.execute(args, now=210)

    def test_cli_prepare_and_message(self):
        registry = self.write_document("registry.json", self.registry)
        genesis = self.write_document("genesis.json", self.stable)
        command = self.write_document("command.json", self.command)
        prefix = ["--registry", registry, "--registry-sha256", self.pin]
        parser = approval.build_parser()
        args = parser.parse_args(prefix + ["prepare", "--database", str(self.database),
                                           "--genesis-release", genesis,
                                           "--operation", "promote", "--command", command,
                                           "--lifetime", "50"])
        statement = approval.execute(args, now=200)
        self.assertEqual(statement, self.statement)
        path = self.write_document("statement.json", statement)
        args = parser.parse_args(prefix + ["message", "--statement", path, "--role", "actor"])
        self.assertEqual(approval.execute(args), approval.message(statement, "actor"))


if __name__ == "__main__":
    unittest.main()
