"""Atomic signed approval, artifact verification and shadow policy tests."""
import copy
import hashlib
import json
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

import canary_approval as approval
import canary_audit as audit
import canary_authorized_release as coordinator
import canary_release as policy


class AuthorizedReleaseTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.state_dir = self.root / "state"
        self.state_dir.mkdir()
        self.database = self.state_dir / "policy.db"
        self.artifacts = self.root / "releases"
        self.artifacts.mkdir()
        self.stable = self.release("a")
        self.candidate = self.release("b")
        self.journal = policy.Journal(self.database, self.stable)
        self.journal.apply_intent("stage-op", {
            "kind": "stage", "actor": "alice", "release": self.candidate,
            "basis_points": 100,
        }, 100)
        self.state = self.journal.read()
        self.health = {
            "release_id": policy.identity(self.candidate), "generation": 1,
            "start": 100, "end": 200, "samples": 100, "errors": 0,
            "p99_ms": 50, "feed_fresh": True, "reconciled": True,
            "shadow_only": True,
            "transport": {"scheme": "http", "hostname": "127.0.0.1", "port": 9000},
        }
        self.registry = {"version": 1, "namespace": "shadow-eu", "identities": []}
        self.keys = {}
        for name, role in (("alice", "actor"), ("bob", "reviewer")):
            private = self.root / (name + ".private")
            subprocess.run(["openssl", "genpkey", "-algorithm", "ED25519",
                            "-out", str(private)], check=True, capture_output=True)
            public = subprocess.check_output(["openssl", "pkey", "-in", str(private),
                                              "-pubout"])
            der = subprocess.check_output(["openssl", "pkey", "-in", str(private),
                                           "-pubout", "-outform", "DER"])
            self.keys[role] = (private, public)
            self.registry["identities"].append({
                "identity": name, "role": role,
                "key_sha256": hashlib.sha256(der).hexdigest(),
            })
        self.registry_path = self.write("registry.json", self.registry)
        self.genesis_path = self.write("genesis.json", self.stable)
        self.pin = approval.digest(self.registry)

    def release(self, label):
        artifact = ("binary-" + label).encode()
        config = ("config-" + label).encode()
        value = {
            "commit": label * 40,
            "artifact_sha256": hashlib.sha256(artifact).hexdigest(),
            "config_sha256": hashlib.sha256(config).hexdigest(),
        }
        directory = self.artifacts / policy.identity(value)
        directory.mkdir()
        (directory / "artifact").write_bytes(artifact)
        (directory / "config").write_bytes(config)
        return value

    def write(self, name, value):
        path = self.root / name
        path.write_bytes(audit.canonical(value))
        return path

    def sign(self, role, statement):
        message = self.root / (role + ".message")
        message.write_bytes(approval.message(statement, role))
        signature = subprocess.check_output([
            "openssl", "pkeyutl", "-sign", "-rawin", "-inkey",
            str(self.keys[role][0]), "-in", str(message),
        ])
        key = self.root / (role + ".public")
        key.write_bytes(self.keys[role][1])
        sig = self.root / (role + ".signature")
        sig.write_bytes(signature)
        return key, sig

    def args(self, action="promote", *, statement_override=None, signature_override=None):
        operation = "promote-op" if action == "promote" else "rollback-op"
        health_path = self.write("health.json", self.health) if action == "promote" else None
        state = policy.Journal.inspect_existing(self.database, self.stable)
        intent = coordinator.build_intent(state, SimpleNamespace(
            action=action, actor="alice", reviewer="bob", health=health_path,
        ))
        issued_at = max(200, state["updated"])
        statement = approval.prepare(state, self.registry, operation, intent,
                                     issued_at, issued_at + 50)
        if statement_override is not None:
            statement = statement_override(statement)
        statement_path = self.write("statement.json", statement)
        actor_key, actor_sig = self.sign("actor", statement)
        reviewer_key, reviewer_sig = self.sign("reviewer", statement)
        if signature_override is not None:
            signature_override(actor_sig, reviewer_sig)
        return SimpleNamespace(
            action=action, database=self.database, genesis_release=self.genesis_path,
            artifact_root=self.artifacts, operation=operation, actor="alice",
            reviewer="bob", health=health_path, registry=self.registry_path,
            registry_sha256=self.pin, statement=statement_path,
            actor_key=actor_key, actor_signature=actor_sig,
            reviewer_key=reviewer_key, reviewer_signature=reviewer_sig,
        )

    def test_approved_promotion_refuses_legacy_health_without_transport_binding(self):
        args = self.args()
        legacy = json.loads(args.health.read_bytes())
        legacy.pop("transport")
        args.health.write_bytes(audit.canonical(legacy))
        before = self.database.read_bytes()
        with self.assertRaisesRegex(ValueError, "transport-bound authenticated health"):
            coordinator.execute(args, now=210)
        self.assertEqual(self.database.read_bytes(), before)

    def test_signed_promotion_is_atomic_with_artifact_receipt_and_shadow_only(self):
        args = self.args()
        result = coordinator.execute(args, now=210)
        self.assertFalse(result["historical_retry"])
        self.assertTrue(result["approval_verification"]["approval_verified"])
        self.assertFalse(result["approval_verification"]["journal_mutated"])
        self.assertFalse(result["deployment_authorized"])
        self.assertTrue(result["shadow_policy_only"])
        self.assertEqual(result["decision_state"]["stable"], self.candidate)
        self.assertEqual(result["artifact_verification"]["release_id"],
                         policy.identity(self.candidate))
        state = policy.Journal.inspect_existing(self.database, self.stable)
        self.assertEqual(state, result["decision_state"])
        replayed = policy.Journal.open_existing(self.database, self.stable).read()
        self.assertEqual(replayed, state)
        retry = coordinator.execute(args, now=211)
        self.assertTrue(retry["historical_retry"])
        self.assertEqual(retry["approval_verification"], result["approval_verification"])

    def test_invalid_signature_does_not_advance_policy(self):
        def corrupt(actor_sig, _reviewer_sig):
            actor_sig.write_bytes(b"x" * 64)
        args = self.args(signature_override=corrupt)
        before = self.database.read_bytes()
        with self.assertRaises(ValueError):
            coordinator.execute(args, now=210)
        self.assertEqual(self.database.read_bytes(), before)
        self.assertEqual(policy.Journal.inspect_existing(self.database, self.stable), self.state)

    def test_signed_statement_binds_remote_health_transport_identity(self):
        self.health["transport"] = {
            "scheme": "https", "hostname": "engine.internal", "port": 9443,
            "ca_sha256": "a" * 64,
            "client_certificate_sha256": "b" * 64,
            "tls_min_version": "1.2",
        }
        args = self.args()
        health = json.loads(args.health.read_text())
        health["transport"]["ca_sha256"] = "c" * 64
        args.health.write_bytes(audit.canonical(health))
        before = self.database.read_bytes()
        with self.assertRaisesRegex(ValueError, "signed statement"):
            coordinator.execute(args, now=210)
        self.assertEqual(self.database.read_bytes(), before)
        self.assertEqual(policy.Journal.inspect_existing(self.database, self.stable), self.state)

    def test_signed_statement_must_match_current_command(self):
        def change(statement):
            altered = copy.deepcopy(statement)
            altered["command"]["health"]["p99_ms"] = 51
            return altered
        args = self.args(statement_override=change)
        before = self.database.read_bytes()
        with self.assertRaises(ValueError):
            coordinator.execute(args, now=210)
        self.assertEqual(self.database.read_bytes(), before)

    def test_artifact_mutation_refuses_and_rolls_back_policy_transaction(self):
        args = self.args()
        config = self.artifacts / policy.identity(self.candidate) / "config"
        config.write_bytes(b"changed")
        before = self.database.read_bytes()
        with self.assertRaises(ValueError):
            coordinator.execute(args, now=210)
        self.assertEqual(self.database.read_bytes(), before)
        self.assertEqual(policy.Journal.inspect_existing(self.database, self.stable), self.state)

    def test_rollback_requires_fresh_independent_approval_and_exact_previous(self):
        promoted = coordinator.execute(self.args(), now=210)
        self.assertEqual(promoted["decision_state"]["stable"], self.candidate)
        rollback_args = self.args("rollback")
        rollback = coordinator.execute(rollback_args, now=220)
        self.assertTrue(rollback["approval_verification"]["approval_verified"])
        self.assertEqual(rollback["decision_state"]["stable"], self.stable)
        self.assertIsNone(rollback["decision_state"]["previous"])
        self.assertFalse(rollback["deployment_authorized"])


    def test_replay_rejects_tampered_approval_receipt_fields(self):
        args = self.args()
        coordinator.execute(args, now=210)
        with self.database.open("rb") as stream:
            original = stream.read()
        with sqlite3.connect(self.database) as db:
            command = json.loads(db.execute(
                "SELECT command FROM events WHERE operation='promote-op'").fetchone()[0])
        for mutate in (
            lambda receipt: receipt.update(state_sha256="0" * 64),
            lambda receipt: receipt.update(reviewed_at=209),
            lambda receipt: receipt.update(deployment_authorized=True),
            lambda receipt: receipt["signatures"]["reviewer"].update(
                identity=receipt["signatures"]["actor"]["identity"]),
        ):
            with self.subTest(mutate=mutate):
                changed = copy.deepcopy(command)
                mutate(changed["approval_verification"])
                with self.assertRaises(ValueError):
                    policy.transition(self.state, changed, 210)
        self.assertEqual(self.database.read_bytes(), original)

    def test_approval_command_cli_is_read_only_and_emits_exact_intent(self):
        health_path = self.write("health.json", self.health)
        before = self.database.read_bytes()
        result = subprocess.run([
            sys.executable, str(Path(coordinator.__file__)),
            "--database", str(self.database),
            "--genesis-release", str(self.genesis_path),
            "--artifact-root", str(self.artifacts),
            "approval-command", "--kind", "promote", "--actor", "alice",
            "--reviewer", "bob", "--health", str(health_path),
        ], check=True, capture_output=True)
        emitted = json.loads(result.stdout)
        self.assertEqual(emitted["command"], coordinator.build_intent(
            self.state, SimpleNamespace(action="promote", actor="alice",
                                        reviewer="bob", health=health_path)))
        self.assertFalse(emitted["deployment_authorized"])
        self.assertEqual(self.database.read_bytes(), before)


    def test_journal_and_audit_replay_reject_approval_operation_mismatch(self):
        args = self.args()
        coordinator.execute(args, now=210)
        with sqlite3.connect(self.database) as db:
            encoded = db.execute(
                "SELECT command FROM events WHERE operation='promote-op'").fetchone()[0]
            command = json.loads(encoded)
            command["approval_verification"]["operation"] = "other-operation"
            db.execute("UPDATE events SET command=? WHERE operation='promote-op'",
                       (policy.canonical(command),))
        with self.assertRaisesRegex(ValueError, "operation does not match"):
            policy.Journal.open_existing(self.database, self.stable).read()
        with self.assertRaisesRegex(ValueError, "operation does not match"):
            audit.audit_snapshot(self.database, self.stable, 220)

    def test_approval_operation_must_match_journal_operation(self):
        args = self.args()
        args.operation = "different-operation"
        before = self.database.read_bytes()
        with self.assertRaises(ValueError):
            coordinator.execute(args, now=210)
        self.assertEqual(self.database.read_bytes(), before)


if __name__ == "__main__":
    unittest.main()
