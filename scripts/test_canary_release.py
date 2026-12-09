from concurrent.futures import ThreadPoolExecutor
import hashlib
from contextlib import closing, redirect_stdout
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
import production_release_gate as gate
import canary_release as canary_cli

from canary_release import Journal, canonical, cohort, identity, read_document

A_ARTIFACT = b"stable release executable bytes"
A_CONFIG = b"stable release runtime configuration"
A = {"commit": "a"*40,
     "artifact_sha256": hashlib.sha256(A_ARTIFACT).hexdigest(),
     "config_sha256": hashlib.sha256(A_CONFIG).hexdigest()}
B = {"commit": "b"*40, "artifact_sha256": "c"*64, "config_sha256": "d"*64}
C = {"commit": "c"*40, "artifact_sha256": "e"*64, "config_sha256": "f"*64}


class CanaryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "policy.db"
        self.j = Journal(self.path, A)

    def stage(self):
        return self.j.apply("stage", {"kind": "stage", "generation": 0, "actor": "operator", "release": B, "basis_points": 500}, 100)

    def event_command(self, operation):
        with self.j.connect() as db:
            row = db.execute("SELECT command FROM events WHERE operation=?", (operation,)).fetchone()
        return json.loads(row[0])

    def promote_command(self):
        return {"kind": "promote", "generation": 1, "actor": "operator", "reviewer": "reviewer",
                "health": {"release_id": identity(B), "generation": 1, "start": 100, "end": 140,
                           "samples": 100, "errors": 1, "p99_ms": 1000, "feed_fresh": True,
                           "reconciled": True, "shadow_only": True}}

    def test_stage_promote_and_exact_rollback_restart(self):
        self.stage()
        command = self.promote_command()
        self.j.apply("promote", command, 141)
        reopened = Journal(self.path, A)
        self.assertEqual(reopened.read()["stable"], B)
        self.assertEqual(reopened.read()["previous"], A)
        rollback = {"kind": "rollback", "generation": 2, "actor": "operator", "reviewer": "reviewer", "target": A}
        reopened.apply("rollback", rollback, 142)
        self.assertEqual(reopened.read()["stable"], A)
        self.assertIsNone(reopened.read()["previous"])
        retry = reopened.apply("promote", command, 150)
        self.assertTrue(retry["historical_retry"])
        self.assertEqual(retry["decision_state"]["stable"], B)
        self.assertEqual(retry["current_state"]["stable"], A)
        with self.assertRaises(ValueError):
            reopened.apply("rollback", dict(rollback, target=C), 151)
        with self.assertRaises(ValueError):
            Journal(self.path, C)

    def test_read_only_inspection_retains_only_last_stable_changing_event(self):
        state, change = Journal.inspect_existing_with_stable_change(self.path, A)
        self.assertEqual(state, self.j.read())
        self.assertIsNone(change)

        self.j.apply_intent("stage-signed", {
            "kind": "stage", "actor": "operator", "release": B, "basis_points": 500,
        }, 100)
        staged, stage_change = Journal.inspect_existing_with_stable_change(self.path, A)
        self.assertEqual(staged["stable"], A)
        self.assertIsNone(stage_change)

        def authorization(current, command, _updated):
            state_digest = hashlib.sha256(
                (canonical(current) + "\n").encode("ascii")
            ).hexdigest()
            return {
                "version": 1,
                "operation": "promote-signed",
                "namespace": "production",
                "generation": current["generation"],
                "statement_sha256": "1" * 64,
                "decision_sha256": "2" * 64,
                "registry_sha256": "3" * 64,
                "state_sha256": state_digest,
                "reviewed_at": 141,
                "signatures": {
                    "actor": {"identity": "actor-one", "key_sha256": "4" * 64,
                               "signature_sha256": "5" * 64},
                    "reviewer": {"identity": "reviewer-one", "key_sha256": "6" * 64,
                                  "signature_sha256": "7" * 64},
                },
                "approval_verified": True,
                "deployment_authorized": False,
                "journal_mutated": False,
            }

        promoted = self.j.apply_intent(
            "promote-signed",
            {
                "kind": "promote", "actor": "actor-one", "reviewer": "reviewer-one",
                "health": {
                    "release_id": identity(B), "generation": 1, "start": 100,
                    "end": 140, "samples": 100, "errors": 0, "p99_ms": 10,
                    "feed_fresh": True, "reconciled": True, "shadow_only": True,
                },
            },
            141,
            authorization_check=authorization,
        )
        self.assertEqual(promoted["decision_state"]["stable"], B)
        replayed, last_change = Journal.inspect_existing_with_stable_change(self.path, A)
        self.assertEqual(replayed["stable"], B)
        self.assertEqual(last_change["generation"], 2)
        self.assertEqual(last_change["operation"], "promote-signed")
        self.assertEqual(last_change["command"]["kind"], "promote")
        self.assertTrue(last_change["command"]["approval_verification"]["approval_verified"])

        self.j.apply_intent("stage-after-promotion", {
            "kind": "stage", "actor": "operator", "release": C, "basis_points": 100,
        }, 142)
        after_stage, retained_change = Journal.inspect_existing_with_stable_change(self.path, A)
        self.assertEqual(after_stage["stable"], B)
        self.assertEqual(retained_change, last_change)

    def test_low_level_apply_cannot_forge_coordinator_approval_receipt(self):
        command = {
            "kind": "promote", "generation": 0, "actor": "operator", "reviewer": "reviewer",
            "health": self.promote_command()["health"],
            "approval_verification": {"approval_verified": True},
        }
        with self.assertRaisesRegex(ValueError, "coordinator-generated"):
            self.j.apply("forged-approval", command, 141)
        self.assertEqual(self.j.read()["generation"], 0)

    def test_operator_intents_bind_current_generation_and_retry_exact_rollback(self):
        staged = self.j.apply_intent("stage-intent", {
            "kind": "stage", "actor": "operator", "release": B, "basis_points": 500,
        }, 100)
        self.assertEqual(staged["decision_state"]["generation"], 1)
        promoted = self.j.apply_intent("promote-intent", {
            "kind": "promote", "actor": "operator", "reviewer": "reviewer",
            "health": self.promote_command()["health"],
        }, 141)
        self.assertEqual(promoted["decision_state"]["stable"], B)
        rolled_back = self.j.apply_intent("rollback-intent", {
            "kind": "rollback", "actor": "operator", "reviewer": "reviewer",
        }, 142)
        self.assertEqual(rolled_back["decision_state"]["stable"], A)
        self.assertEqual(rolled_back["decision_state"]["previous"], None)
        self.assertEqual(self.j.read()["generation"], 3)

        # A retry after a later state change returns the original decision and
        # never reinterprets the rollback target from the new policy head.
        self.j.apply_intent("stage-next", {
            "kind": "stage", "actor": "operator", "release": C, "basis_points": 100,
        }, 143)
        retry = self.j.apply_intent("rollback-intent", {
            "kind": "rollback", "actor": "operator", "reviewer": "reviewer",
        }, 144)
        self.assertTrue(retry["historical_retry"])
        self.assertEqual(retry["decision_state"]["stable"], A)
        self.assertEqual(retry["current_state"]["candidate"], C)
        with self.assertRaises(ValueError):
            self.j.apply_intent("rollback-intent", {
                "kind": "rollback", "actor": "operator", "reviewer": "operator",
            }, 145)

    def test_operator_intent_rollback_aborts_canary_and_cli_is_idempotent(self):
        genesis = self.path.parent / "genesis.json"
        genesis.write_text(json.dumps(A))
        artifact_root = self.path.parent / "artifacts"
        artifact_root.mkdir(mode=0o700)
        from canary_release import identity as release_identity
        stable_bundle = artifact_root / release_identity(A)
        stable_bundle.mkdir(mode=0o700)
        (stable_bundle / "artifact").write_bytes(A_ARTIFACT)
        (stable_bundle / "config").write_bytes(A_CONFIG)
        (stable_bundle / "artifact").chmod(0o600)
        (stable_bundle / "config").chmod(0o600)
        artifact_bytes = b"versioned candidate binary"
        config_bytes = b"versioned candidate configuration"
        candidate_release = {
            "commit": "c" * 40,
            "artifact_sha256": hashlib.sha256(artifact_bytes).hexdigest(),
            "config_sha256": hashlib.sha256(config_bytes).hexdigest(),
        }
        bundle = artifact_root / release_identity(candidate_release)
        bundle.mkdir(mode=0o700)
        (bundle / "artifact").write_bytes(artifact_bytes)
        (bundle / "config").write_bytes(config_bytes)
        (bundle / "artifact").chmod(0o600)
        (bundle / "config").chmod(0o600)
        candidate = self.path.parent / "candidate.json"
        candidate.write_text(json.dumps(candidate_release))
        cli = [sys.executable, str(Path(__file__).with_name("canary_release.py")),
               "--database", str(self.path), "--genesis-release", str(genesis)]

        staged = subprocess.run(cli + ["stage", "--operation", "stage-cli", "--actor", "operator",
                                       "--release", str(candidate), "--artifact-root", str(artifact_root),
                                       "--basis-points", "100"],
                                capture_output=True, text=True, check=True)
        self.assertFalse(json.loads(staged.stdout)["deployment_authorized"])
        retried = subprocess.run(cli + ["stage", "--operation", "stage-cli", "--actor", "operator",
                                        "--release", str(candidate), "--artifact-root", str(artifact_root),
                                        "--basis-points", "100"],
                                 capture_output=True, text=True, check=True)
        self.assertTrue(json.loads(retried.stdout)["historical_retry"])

        aborted = subprocess.run(cli + ["rollback", "--operation", "abort-cli", "--actor", "operator",
                                        "--reviewer", "reviewer", "--artifact-root", str(artifact_root)],
                                 capture_output=True, text=True, check=True)
        self.assertEqual(json.loads(aborted.stdout)["decision_state"]["stable"], A)
        retried = subprocess.run(cli + ["rollback", "--operation", "abort-cli", "--actor", "operator",
                                        "--reviewer", "reviewer", "--artifact-root", str(artifact_root)],
                                 capture_output=True, text=True, check=True)
        self.assertTrue(json.loads(retried.stdout)["historical_retry"])
        self.assertIsNone(self.j.read()["candidate"])
        self.assertEqual(self.j.read()["stable"], A)

    def prepare_cli_flow(self, prefix):
        artifact_root = self.path.parent / f"{prefix}-artifacts"
        artifact_root.mkdir(mode=0o700)
        from canary_release import identity as release_identity
        stable_bundle = artifact_root / release_identity(A)
        stable_bundle.mkdir(mode=0o700)
        for name, raw in (("artifact", A_ARTIFACT), ("config", A_CONFIG)):
            path = stable_bundle / name
            path.write_bytes(raw)
            path.chmod(0o600)
        artifact_bytes = b"release candidate executable bytes"
        config_bytes = b"release candidate config bytes"
        candidate = {"commit": "c" * 40,
                     "artifact_sha256": hashlib.sha256(artifact_bytes).hexdigest(),
                     "config_sha256": hashlib.sha256(config_bytes).hexdigest()}
        bundle = artifact_root / release_identity(candidate)
        bundle.mkdir(mode=0o700)
        for name, raw in (("artifact", artifact_bytes), ("config", config_bytes)):
            path = bundle / name
            path.write_bytes(raw)
            path.chmod(0o600)
        candidate_path = self.path.parent / f"{prefix}-candidate.json"
        candidate_path.write_text(json.dumps(candidate))
        health_path = self.path.parent / f"{prefix}-health.json"
        health_path.write_text(json.dumps({
            "release_id": release_identity(candidate), "generation": 1,
            "start": 100, "end": 140, "samples": 100, "errors": 1,
            "p99_ms": 800, "feed_fresh": True, "reconciled": True,
            "shadow_only": True,
        }))
        genesis_path = self.path.parent / f"{prefix}-genesis.json"
        genesis_path.write_text(json.dumps(A))
        base = ["canary_release.py", "--database", str(self.path),
                "--genesis-release", str(genesis_path)]
        return artifact_root, stable_bundle, bundle, candidate, candidate_path, health_path, base

    def invoke_cli(self, base, arguments, now):
        output = io.StringIO()
        with patch("sys.argv", base + arguments), patch("time.time", return_value=now), \
                redirect_stdout(output):
            code = canary_cli.main()
        return code, output.getvalue()

    def test_typed_cli_stage_promote_and_rollback_journal_artifact_receipts(self):
        root, _stable, _bundle, candidate, candidate_path, health, base = self.prepare_cli_flow("typed-flow")
        code, staged = self.invoke_cli(base, ["stage", "--operation", "stage-flow",
            "--actor", "operator", "--release", str(candidate_path),
            "--artifact-root", str(root), "--basis-points", "250"], 100)
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(staged)["decision_state"]["generation"], 1)
        self.assertEqual(self.event_command("stage-flow")["artifact_verification"]["release_id"],
                         identity(candidate))

        code, promoted = self.invoke_cli(base, ["promote", "--operation", "promote-flow",
            "--actor", "operator", "--reviewer", "reviewer", "--health", str(health),
            "--artifact-root", str(root)], 141)
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(promoted)["decision_state"]["stable"], candidate)
        self.assertEqual(self.event_command("promote-flow")["artifact_verification"]["release_id"],
                         identity(candidate))

        code, rolled_back = self.invoke_cli(base, ["rollback", "--operation", "rollback-flow",
            "--actor", "operator", "--reviewer", "reviewer", "--artifact-root", str(root)], 142)
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(rolled_back)["decision_state"]["stable"], A)
        self.assertEqual(self.event_command("rollback-flow")["artifact_verification"]["release_id"],
                         identity(A))
        code, retry = self.invoke_cli(base, ["rollback", "--operation", "rollback-flow",
            "--actor", "operator", "--reviewer", "reviewer", "--artifact-root", str(root)], 150)
        self.assertEqual(code, 0)
        self.assertTrue(json.loads(retry)["historical_retry"])

    def test_cli_promotion_reverifies_candidate_before_journal_commit(self):
        root, _stable, bundle, candidate, candidate_path, health, base = self.prepare_cli_flow("promote-check")
        code, _ = self.invoke_cli(base, ["stage", "--operation", "stage-check",
            "--actor", "operator", "--release", str(candidate_path),
            "--artifact-root", str(root), "--basis-points", "250"], 100)
        self.assertEqual(code, 0)
        candidate_binary = bundle / "artifact"
        original = candidate_binary.read_bytes()
        candidate_binary.write_bytes(b"tampered candidate")
        code, output = self.invoke_cli(base, ["promote", "--operation", "bad-promote",
            "--actor", "operator", "--reviewer", "reviewer", "--health", str(health),
            "--artifact-root", str(root)], 141)
        self.assertEqual((code, output), (1, ""))
        self.assertEqual(self.j.read()["generation"], 1)
        self.assertEqual(self.j.read()["stable"], A)
        candidate_binary.write_bytes(original)
        code, _ = self.invoke_cli(base, ["promote", "--operation", "good-promote",
            "--actor", "operator", "--reviewer", "reviewer", "--health", str(health),
            "--artifact-root", str(root)], 142)
        self.assertEqual(code, 0)
        self.assertEqual(self.j.read()["generation"], 2)
        self.assertEqual(self.j.read()["stable"], candidate)

    def test_cli_rollback_reverifies_previous_release_before_journal_commit(self):
        root, stable, _bundle, candidate, candidate_path, health, base = self.prepare_cli_flow("rollback-check")
        code, _ = self.invoke_cli(base, ["stage", "--operation", "stage-rollback-check",
            "--actor", "operator", "--release", str(candidate_path),
            "--artifact-root", str(root), "--basis-points", "250"], 100)
        self.assertEqual(code, 0)
        code, _ = self.invoke_cli(base, ["promote", "--operation", "promote-rollback-check",
            "--actor", "operator", "--reviewer", "reviewer", "--health", str(health),
            "--artifact-root", str(root)], 141)
        self.assertEqual(code, 0)
        stable_binary = stable / "artifact"
        original = stable_binary.read_bytes()
        stable_binary.write_bytes(b"tampered rollback target")
        code, output = self.invoke_cli(base, ["rollback", "--operation", "bad-rollback",
            "--actor", "operator", "--reviewer", "reviewer", "--artifact-root", str(root)], 142)
        self.assertEqual((code, output), (1, ""))
        self.assertEqual(self.j.read()["generation"], 2)
        self.assertEqual(self.j.read()["stable"], candidate)
        stable_binary.write_bytes(original)
        code, _ = self.invoke_cli(base, ["rollback", "--operation", "good-rollback",
            "--actor", "operator", "--reviewer", "reviewer", "--artifact-root", str(root)], 143)
        self.assertEqual(code, 0)
        self.assertEqual(self.j.read()["generation"], 3)
        self.assertEqual(self.j.read()["stable"], A)

    def test_cli_promotion_reverifies_candidate_configuration_before_journal_commit(self):
        root, _stable, bundle, candidate, candidate_path, health, base = self.prepare_cli_flow("promote-config-check")
        code, _ = self.invoke_cli(base, ["stage", "--operation", "stage-config-check",
            "--actor", "operator", "--release", str(candidate_path),
            "--artifact-root", str(root), "--basis-points", "250"], 100)
        self.assertEqual(code, 0)
        config = bundle / "config"
        original = config.read_bytes()
        config.write_bytes(b"tampered candidate configuration")
        code, output = self.invoke_cli(base, ["promote", "--operation", "bad-config-promote",
            "--actor", "operator", "--reviewer", "reviewer", "--health", str(health),
            "--artifact-root", str(root)], 141)
        self.assertEqual((code, output), (1, ""))
        self.assertEqual(self.j.read()["generation"], 1)
        config.write_bytes(original)
        code, _ = self.invoke_cli(base, ["promote", "--operation", "good-config-promote",
            "--actor", "operator", "--reviewer", "reviewer", "--health", str(health),
            "--artifact-root", str(root)], 142)
        self.assertEqual(code, 0)
        self.assertEqual(self.j.read()["generation"], 2)
        self.assertEqual(self.j.read()["stable"], candidate)

    def test_cli_rollback_reverifies_previous_configuration_before_journal_commit(self):
        root, stable, _bundle, candidate, candidate_path, health, base = self.prepare_cli_flow("rollback-config-check")
        code, _ = self.invoke_cli(base, ["stage", "--operation", "stage-config-rollback",
            "--actor", "operator", "--release", str(candidate_path),
            "--artifact-root", str(root), "--basis-points", "250"], 100)
        self.assertEqual(code, 0)
        code, _ = self.invoke_cli(base, ["promote", "--operation", "promote-config-rollback",
            "--actor", "operator", "--reviewer", "reviewer", "--health", str(health),
            "--artifact-root", str(root)], 141)
        self.assertEqual(code, 0)
        config = stable / "config"
        original = config.read_bytes()
        config.write_bytes(b"tampered rollback configuration")
        code, output = self.invoke_cli(base, ["rollback", "--operation", "bad-config-rollback",
            "--actor", "operator", "--reviewer", "reviewer", "--artifact-root", str(root)], 142)
        self.assertEqual((code, output), (1, ""))
        self.assertEqual(self.j.read()["generation"], 2)
        self.assertEqual(self.j.read()["stable"], candidate)
        config.write_bytes(original)
        code, _ = self.invoke_cli(base, ["rollback", "--operation", "good-config-rollback",
            "--actor", "operator", "--reviewer", "reviewer", "--artifact-root", str(root)], 143)
        self.assertEqual(code, 0)
        self.assertEqual(self.j.read()["generation"], 3)
        self.assertEqual(self.j.read()["stable"], A)

    def test_typed_cli_promotion_refuses_unhealthy_receipt_without_advancing(self):
        staged = self.j.apply_intent("stage-for-cli-gate", {
            "kind": "stage", "actor": "operator", "release": B, "basis_points": 100,
        }, 100)
        self.assertEqual(staged["decision_state"]["generation"], 1)
        health_path = self.path.parent / "bad-health.json"
        health = {
            "release_id": identity(B), "generation": 1, "start": 100, "end": 140,
            "samples": 100, "errors": 2, "p99_ms": 900, "feed_fresh": True,
            "reconciled": True, "shadow_only": True,
        }
        health_path.write_text(json.dumps(health))
        genesis_path = self.path.parent / "genesis-cli.json"
        genesis_path.write_text(json.dumps(A))
        artifact_root = self.path.parent / "empty-cli-artifacts"
        artifact_root.mkdir(mode=0o700)
        output = io.StringIO()
        with patch("sys.argv", ["canary_release.py", "--database", str(self.path),
                                 "--genesis-release", str(genesis_path), "promote",
                                 "--operation", "bad-promote", "--actor", "operator",
                                 "--reviewer", "reviewer", "--health", str(health_path),
                                 "--artifact-root", str(artifact_root)]), \
                patch("time.time", return_value=141), redirect_stdout(output):
            code = canary_cli.main()
        self.assertEqual(code, 1)
        self.assertEqual(output.getvalue(), "")
        self.assertEqual(self.j.read()["generation"], 1)
        with self.j.connect() as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM events").fetchone()[0], 1)

    def test_cli_stage_requires_real_artifact_and_config_bytes_before_mutation(self):
        genesis = self.path.parent / "genesis.json"
        genesis.write_text(json.dumps(A))
        candidate = self.path.parent / "candidate.json"
        candidate.write_text(json.dumps(B))
        artifact_root = self.path.parent / "empty-artifacts"
        artifact_root.mkdir()
        cli = [sys.executable, str(Path(__file__).with_name("canary_release.py")),
               "--database", str(self.path), "--genesis-release", str(genesis),
               "stage", "--operation", "stage-missing", "--actor", "operator",
               "--release", str(candidate), "--artifact-root", str(artifact_root),
               "--basis-points", "100"]
        result = subprocess.run(cli, capture_output=True, text=True)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(self.j.read()["generation"], 0)

    def test_same_operation_intent_race_commits_one_event_and_returns_one_retry(self):
        intent = {
            "kind": "stage", "actor": "operator", "release": B, "basis_points": 250,
        }

        def attempt(_):
            return self.j.apply_intent("same-operation-race", intent, 100)

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(attempt, range(2)))
        self.assertEqual(sum(not result["historical_retry"] for result in results), 1)
        self.assertEqual(sum(result["historical_retry"] for result in results), 1)
        self.assertEqual(self.j.read()["generation"], 1)
        with self.j.connect() as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM events").fetchone()[0], 1)

    def test_reused_operation_id_with_different_intent_is_rejected(self):
        self.j.apply_intent("intent-conflict", {
            "kind": "stage", "actor": "operator", "release": B, "basis_points": 250,
        }, 100)
        for changed in (
            {"kind": "stage", "actor": "other", "release": B, "basis_points": 250},
            {"kind": "stage", "actor": "operator", "release": C, "basis_points": 250},
            {"kind": "stage", "actor": "operator", "release": B, "basis_points": 251},
        ):
            with self.subTest(intent=changed), self.assertRaisesRegex(ValueError, "operation identity conflict"):
                self.j.apply_intent("intent-conflict", changed, 101)
        self.assertEqual(self.j.read()["generation"], 1)
        self.assertEqual(self.j.read()["candidate"], B)

    def test_typed_stage_refuses_invalid_candidate_and_cohort_without_journal_rows(self):
        invalid = (
            {"kind": "stage", "actor": "operator", "release": A, "basis_points": 100},
            {"kind": "stage", "actor": "operator", "release": B, "basis_points": 0},
            {"kind": "stage", "actor": "operator", "release": B, "basis_points": 1001},
            {"kind": "stage", "actor": "operator", "release": B, "basis_points": True},
            {"kind": "stage", "actor": "bad actor", "release": B, "basis_points": 100},
        )
        for index, intent in enumerate(invalid):
            with self.subTest(intent=intent), self.assertRaises(ValueError):
                self.j.apply_intent(f"invalid-stage-{index}", intent, 100)
        self.assertEqual(self.j.read()["generation"], 0)
        with self.j.connect() as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM events").fetchone()[0], 0)

    def test_typed_promotion_rejects_extra_or_missing_health_fields(self):
        self.j.apply_intent("stage-health-schema", {
            "kind": "stage", "actor": "operator", "release": B, "basis_points": 100,
        }, 100)
        valid = self.promote_command()["health"]
        for health in (dict(valid, deployment_authorized=True),
                       {key: value for key, value in valid.items() if key != "shadow_only"}):
            with self.subTest(health=health), self.assertRaises(ValueError):
                self.j.apply_intent("bad-health-schema", {
                    "kind": "promote", "actor": "operator", "reviewer": "reviewer",
                    "health": health,
                }, 141)
            self.assertEqual(self.j.read()["generation"], 1)

    def test_typed_rollback_replays_after_restart_and_preserves_later_head(self):
        self.j.apply_intent("restart-stage", {
            "kind": "stage", "actor": "operator", "release": B, "basis_points": 500,
        }, 100)
        self.j.apply_intent("restart-promote", {
            "kind": "promote", "actor": "operator", "reviewer": "reviewer",
            "health": self.promote_command()["health"],
        }, 141)
        decision = self.j.apply_intent("restart-rollback", {
            "kind": "rollback", "actor": "operator", "reviewer": "reviewer",
        }, 142)
        reopened = Journal.open_existing(self.path, A)
        self.assertEqual(reopened.read()["stable"], A)
        reopened.apply_intent("after-rollback-stage", {
            "kind": "stage", "actor": "operator", "release": C, "basis_points": 100,
        }, 143)
        retry = reopened.apply_intent("restart-rollback", {
            "kind": "rollback", "actor": "operator", "reviewer": "reviewer",
        }, 144)
        self.assertTrue(retry["historical_retry"])
        self.assertEqual(retry["decision_state"], decision["decision_state"])
        self.assertEqual(retry["current_state"]["candidate"], C)
        self.assertEqual(Journal.open_existing(self.path, A).read()["candidate"], C)

    def test_typed_intents_reject_unknown_fields_and_invalid_operation_ids(self):
        invalid = (
            ("bad/id", {"kind": "stage", "actor": "operator", "release": B, "basis_points": 100}),
            ("extra-field", {"kind": "stage", "actor": "operator", "release": B,
                              "basis_points": 100, "deployment_authorized": True}),
            ("missing-field", {"kind": "stage", "actor": "operator", "release": B}),
            ("unknown-kind", {"kind": "deploy", "actor": "operator"}),
        )
        for operation, intent in invalid:
            with self.subTest(operation=operation), self.assertRaises(ValueError):
                self.j.apply_intent(operation, intent, 100)
        self.assertEqual(self.j.read()["generation"], 0)

    def test_cli_stage_rejects_symlinked_or_mismatched_artifact_roots(self):
        genesis = self.path.parent / "genesis.json"
        genesis.write_text(json.dumps(A))
        candidate = self.path.parent / "candidate.json"
        candidate.write_text(json.dumps(B))
        actual_root = self.path.parent / "actual-artifacts"
        actual_root.mkdir()
        alias = self.path.parent / "artifact-alias"
        alias.symlink_to(actual_root, target_is_directory=True)
        cli = [sys.executable, str(Path(__file__).with_name("canary_release.py")),
               "--database", str(self.path), "--genesis-release", str(genesis),
               "stage", "--operation", "stage-unsafe-root", "--actor", "operator",
               "--release", str(candidate), "--basis-points", "100"]
        for root in (alias, actual_root):
            result = subprocess.run(cli + ["--artifact-root", str(root)], capture_output=True, text=True)
            self.assertEqual(result.returncode, 1)
            self.assertEqual(self.j.read()["generation"], 0)

    def test_precommit_artifact_change_rolls_back_the_policy_transaction(self):
        checks = 0

        def changing_artifact(state):
            nonlocal checks
            checks += 1
            if checks == 2:
                raise ValueError("candidate artifact changed before commit")
            selected = state["candidate"]
            return {
                "release_id": identity(selected),
                "artifact": {"bytes": 10, "sha256": selected["artifact_sha256"]},
                "config": {"bytes": 10, "sha256": selected["config_sha256"]},
            }

        with self.assertRaisesRegex(ValueError, "changed before commit"):
            self.j.apply_intent("stage-race", {
                "kind": "stage", "actor": "operator", "release": B, "basis_points": 100,
            }, 100, precommit_check=changing_artifact)
        self.assertEqual(checks, 2)
        self.assertEqual(self.j.read()["generation"], 0)
        with self.j.connect() as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM events").fetchone()[0], 0)

    def test_artifact_verification_receipt_is_replayed_and_bound_to_selected_release(self):
        receipt = {
            "release_id": identity(B),
            "artifact": {"bytes": 10, "sha256": B["artifact_sha256"]},
            "config": {"bytes": 20, "sha256": B["config_sha256"]},
        }
        result = self.j.apply_intent("receipt-stage", {
            "kind": "stage", "actor": "operator", "release": B, "basis_points": 100,
        }, 100, precommit_check=lambda _state: receipt)
        self.assertEqual(result["artifact_verification"], receipt)
        self.assertEqual(self.event_command("receipt-stage")["artifact_verification"], receipt)
        self.assertEqual(self.j.read()["candidate"], B)

        command = self.event_command("receipt-stage")
        command["artifact_verification"]["release_id"] = "0" * 64
        with self.j.connect() as db:
            db.execute("UPDATE events SET command=? WHERE operation=?",
                       (canonical(command), "receipt-stage"))
        with self.assertRaisesRegex(ValueError, "artifact verification release mismatch"):
            self.j.read()

    def test_typed_intent_refuses_malformed_artifact_verification_receipts(self):
        valid = {
            "release_id": identity(B),
            "artifact": {"bytes": 10, "sha256": B["artifact_sha256"]},
            "config": {"bytes": 20, "sha256": B["config_sha256"]},
        }
        invalid = []
        wrong_digest = json.loads(json.dumps(valid))
        wrong_digest["artifact"]["sha256"] = "0" * 64
        invalid.append(wrong_digest)
        wrong_size = json.loads(json.dumps(valid))
        wrong_size["config"]["bytes"] = 0
        invalid.append(wrong_size)
        wrong_release = json.loads(json.dumps(valid))
        wrong_release["release_id"] = "0" * 64
        invalid.append(wrong_release)
        wrong_config = json.loads(json.dumps(valid))
        wrong_config["config"]["sha256"] = "0" * 64
        invalid.append(wrong_config)
        boolean_size = json.loads(json.dumps(valid))
        boolean_size["artifact"]["bytes"] = True
        invalid.append(boolean_size)
        extra = dict(valid, deployment_authorized=True)
        invalid.append(extra)
        for index, receipt in enumerate(invalid):
            with self.subTest(receipt=receipt), self.assertRaises(ValueError):
                self.j.apply_intent(f"bad-artifact-receipt-{index}", {
                    "kind": "stage", "actor": "operator", "release": B, "basis_points": 100,
                }, 100, precommit_check=lambda _state, value=receipt: value)
        self.assertEqual(self.j.read()["generation"], 0)
        with self.j.connect() as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM events").fetchone()[0], 0)

    def test_exact_historical_retry_returns_original_artifact_receipt_without_rechecking(self):
        receipt = {
            "release_id": identity(B),
            "artifact": {"bytes": 10, "sha256": B["artifact_sha256"]},
            "config": {"bytes": 20, "sha256": B["config_sha256"]},
        }
        checks = 0

        def verify(_state):
            nonlocal checks
            checks += 1
            return receipt

        intent = {"kind": "stage", "actor": "operator", "release": B, "basis_points": 100}
        first = self.j.apply_intent("receipt-retry", intent, 100, precommit_check=verify)
        self.assertEqual(checks, 2)
        retry = self.j.apply_intent("receipt-retry", intent, 101)
        self.assertTrue(retry["historical_retry"])
        self.assertEqual(retry["artifact_verification"], first["artifact_verification"])
        self.assertEqual(checks, 2)

    def test_low_level_apply_cannot_forge_coordinator_artifact_receipt(self):
        command = {
            "kind": "stage", "generation": 0, "actor": "operator",
            "release": B, "basis_points": 100,
            "artifact_verification": {
                "release_id": identity(B),
                "artifact": {"bytes": 10, "sha256": B["artifact_sha256"]},
                "config": {"bytes": 20, "sha256": B["config_sha256"]},
            },
        }
        with self.assertRaisesRegex(ValueError, "coordinator-generated"):
            self.j.apply("forged-receipt", command, 100)
        self.assertEqual(self.j.read()["generation"], 0)

    def test_intent_generation_race_has_one_winner(self):
        def attempt(candidate):
            try:
                self.j.apply_intent("stage-" + candidate["commit"], {
                    "kind": "stage", "actor": "operator", "release": candidate,
                    "basis_points": 250,
                }, 100)
                return True
            except ValueError:
                return False

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(attempt, [B, C]))
        self.assertEqual(sum(outcomes), 1)
        self.assertEqual(self.j.read()["generation"], 1)
        self.assertIn(self.j.read()["candidate"], (B, C))

    def test_operator_intent_rollback_refuses_when_no_previous_release_exists(self):
        with self.assertRaisesRegex(ValueError, "no rollback target"):
            self.j.apply_intent("rollback-empty", {
                "kind": "rollback", "actor": "operator", "reviewer": "reviewer",
            }, 100)
        self.assertEqual(self.j.read()["generation"], 0)

    def test_bad_health_fails_closed_without_consuming_generation(self):
        self.stage()
        for key, value in [("release_id", identity(C)), ("generation", 0), ("start", 99),
                           ("end", 125), ("samples", 99), ("errors", 2), ("p99_ms", 1001),
                           ("feed_fresh", False), ("reconciled", False), ("shadow_only", False),
                           ("samples", True), ("end", 200)]:
            with self.subTest(key=key, value=value):
                cmd = self.promote_command()
                cmd["health"][key] = value
                with self.assertRaises(ValueError):
                    self.j.apply("bad", cmd, 141)
                self.assertEqual(self.j.read()["generation"], 1)
        with self.assertRaises(ValueError):
            self.j.apply("stale", self.promote_command(), 201)
        with self.assertRaises(ValueError):
            self.j.apply("same", dict(self.promote_command(), reviewer="operator"), 141)

    def test_canary_abort_preserves_stable(self):
        self.stage()
        cmd = {"kind": "rollback", "generation": 1, "actor": "a", "reviewer": "b", "target": C}
        with self.assertRaises(ValueError):
            self.j.apply("abort", cmd, 101)
        self.j.apply("abort", dict(cmd, target=A), 101)
        self.assertEqual(self.j.read()["stable"], A)
        self.assertIsNone(self.j.read()["candidate"])

    def test_generation_race_and_cohort(self):
        def attempt(candidate):
            try:
                self.j.apply(identity(candidate), {"kind": "stage", "generation": 0, "actor": "a",
                                                   "release": candidate, "basis_points": 1000}, 1)
                return True
            except ValueError:
                return False
        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertEqual(sum(pool.map(attempt, [B, C])), 1)
        first = [cohort(B, f"worker-{i}", 1000) for i in range(1000)]
        self.assertEqual(first, [cohort(B, f"worker-{i}", 1000) for i in range(1000)])
        self.assertGreater(sum(first), 50)
        self.assertLess(sum(first), 150)
        with self.assertRaises(ValueError):
            cohort(B, "worker", 1001)

    def test_cli_inspect_and_apply_refuses_duplicate_keys(self):
        genesis = self.path.parent / "genesis.json"
        genesis.write_text(json.dumps(A))
        cmd = self.path.parent / "command.json"
        cmd.write_text('{"kind":"stage","kind":"rollback"}')
        cli = [sys.executable, str(Path(__file__).with_name("canary_release.py")),
               "--database", str(self.path), "--genesis-release", str(genesis)]
        result = subprocess.run(cli + ["inspect"], capture_output=True, text=True, check=True)
        self.assertFalse(json.loads(result.stdout)["deployment_authorized"])
        result = subprocess.run(cli + ["apply", "--operation", "dup", "--command", str(cmd)],
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(self.j.read()["generation"], 0)

    def test_document_rejects_unsafe_leaves_and_invalid_json(self):
        root = self.path.parent
        path = root / "input.json"
        path.write_text(json.dumps(A))
        self.assertEqual(read_document(path), A)
        alias = root / "alias"
        alias.symlink_to(path)
        with self.assertRaises(OSError):
            read_document(alias)
        alias.unlink()
        os.link(path, alias)
        with self.assertRaises(ValueError):
            read_document(path)
        alias.unlink()
        os.mkfifo(alias)
        with self.assertRaises(ValueError):
            read_document(alias)
        with self.assertRaises(ValueError):
            read_document(root)
        for data in (b"", b"[]", b"null", b'{"a":NaN}', b'{"a":Infinity}', b"\xff", b" " * 8193):
            with self.subTest(data=data[:20]):
                path.write_bytes(data)
                with self.assertRaises(ValueError):
                    read_document(path)

    def test_document_replacement_during_read(self):
        path = self.path.parent / "policy.json"
        raw = json.dumps(A).encode()
        path.write_bytes(raw)
        original = gate.read_regular
        def replaced(fd, limit, consume):
            original(fd, limit, consume)
            path.rename(path.with_name("old.json"))
            path.write_bytes(raw)
        with patch.object(gate, "read_regular", side_effect=replaced), self.assertRaises(ValueError):
            read_document(path)
        self.assertEqual(read_document(path), A)

    def test_document_parent_replacement_and_symlink_refused(self):
        parent = self.path.parent / "inputs"
        parent.mkdir()
        path = parent / "policy.json"
        raw = json.dumps(A).encode()
        path.write_bytes(raw)
        alias = parent.with_name("alias-parent")
        alias.symlink_to(parent, target_is_directory=True)
        with self.assertRaises(OSError):
            read_document(alias / path.name)
        original = gate.read_regular
        def replaced(fd, limit, consume):
            original(fd, limit, consume)
            parent.rename(parent.with_name("old-parent"))
            parent.mkdir()
            path.write_bytes(raw)
        with patch.object(gate, "read_regular", side_effect=replaced), self.assertRaises(ValueError):
            read_document(path)

    def test_document_rejects_noninteger_json(self):
        path = self.path.parent / "policy.json"
        for raw in (b'{"a":1.0}', b'{"a":1e999}', b'{"a":1e0}'):
            path.write_bytes(raw)
            with self.assertRaises(ValueError):
                read_document(path)

    def test_cli_requires_explicit_init_and_inspect_is_readonly(self):
        genesis = self.path.parent / "genesis.json"
        genesis.write_text(json.dumps(A))
        missing = self.path.parent / "missing.db"
        cmd = self.path.parent / "command.json"
        cmd.write_text(json.dumps({"kind": "stage", "generation": 0, "actor": "a", "release": B, "basis_points": 500}))
        cli = [sys.executable, str(Path(__file__).with_name("canary_release.py")),
               "--database", str(missing), "--genesis-release", str(genesis)]
        apply = ["apply", "--operation", "stage", "--command", str(cmd)]
        for action in (["inspect"], apply):
            result = subprocess.run(cli + action, capture_output=True, timeout=5)
            self.assertEqual(result.returncode, 1)
            self.assertEqual(result.stdout, b"")
            self.assertFalse(missing.exists())
        subprocess.run(cli + ["init"], capture_output=True, check=True, timeout=5)
        before = missing.read_bytes()
        result = subprocess.run(cli + ["inspect"], capture_output=True, check=True, timeout=5)
        self.assertEqual(json.loads(result.stdout)["current_state"]["generation"], 0)
        self.assertEqual(missing.read_bytes(), before)
        subprocess.run(cli + apply, capture_output=True, check=True, timeout=5)
        self.assertEqual(Journal.inspect_existing(missing, A)["generation"], 1)
        genesis.write_text(json.dumps(C))
        self.assertEqual(subprocess.run(cli + apply, capture_output=True, timeout=5).returncode, 1)
        self.assertEqual(Journal.inspect_existing(missing, A)["generation"], 1)

    def test_schema_refuses_unexpected_objects_before_mutation(self):
        for statement, cleanup in (
            ("CREATE TRIGGER surprise AFTER INSERT ON events BEGIN DELETE FROM events; END", "DROP TRIGGER surprise"),
            ("CREATE VIEW surprise AS SELECT * FROM events", "DROP VIEW surprise"),
            ("CREATE TABLE surprise (value TEXT)", "DROP TABLE surprise"),
            ("CREATE INDEX surprise ON events(observed_at)", "DROP INDEX surprise"),
        ):
            with self.subTest(statement=statement):
                with closing(sqlite3.connect(self.path)) as db, db:
                    db.execute(statement)
                for action in (self.j.read, self.stage, lambda: Journal(self.path, A),
                               lambda: Journal.inspect_existing(self.path, A)):
                    with self.assertRaises(ValueError):
                        action()
                with closing(sqlite3.connect(self.path)) as db, db:
                    self.assertEqual(db.execute("SELECT count(*) FROM events").fetchone(), (0,))
                    db.execute(cleanup)
        self.stage()
        self.assertEqual(self.j.read()["generation"], 1)

    def test_existing_read_binds_genesis_and_missing_db_is_not_created(self):
        with closing(sqlite3.connect(self.path)) as db, db:
            from canary_release import canonical, initial
            db.execute("UPDATE genesis SET state=?", (canonical(initial(C)),))
        for action in (self.j.read, self.stage, lambda: Journal.open_existing(self.path, A).read()):
            with self.assertRaises(ValueError):
                action()
        self.path.unlink()
        with self.assertRaises(sqlite3.Error):
            self.j.read()
        self.assertFalse(self.path.exists())

    def test_replay_refuses_oversized_and_nontext_rows(self):
        self.stage()
        with closing(sqlite3.connect(self.path)) as db, db:
            original = db.execute("SELECT command FROM events WHERE sequence=1").fetchone()[0]
        for bad in (b"{}", "é" * 4097, "x" * 70000, '{"kind":"stage","kind":"stage"}'):
            with self.subTest(length=len(bad)):
                with closing(sqlite3.connect(self.path)) as db, db:
                    db.execute("UPDATE events SET command=?", (bad,))
                for action in (self.j.read, self.stage, lambda: Journal.inspect_existing(self.path, A)):
                    with self.assertRaises((ValueError, sqlite3.Error)):
                        action()
                with closing(sqlite3.connect(self.path)) as db, db:
                    db.execute("UPDATE events SET command=?", (original,))
        self.assertEqual(self.j.read()["generation"], 1)

    def test_journal_connections_closed_on_success_and_refusal(self):
        connect = sqlite3.connect
        opened = []
        def tracked(*args, **kwargs):
            db = connect(*args, **kwargs)
            opened.append(db)
            return db
        with patch('canary_release.sqlite3.connect', side_effect=tracked):
            self.j.read()
            self.stage()
            Journal.inspect_existing(self.path, A)
            with self.assertRaises(ValueError):
                Journal.inspect_existing(self.path, C)
            with self.assertRaises(ValueError):
                self.j.apply("conflict", {"kind": "stage", "generation": 0,
                                           "actor": "a", "release": C, "basis_points": 500}, 101)
            with self.assertRaises(ValueError):
                Journal(self.path, C)
        self.assertEqual(len(opened), 6)
        for db in opened:
            with self.assertRaises(sqlite3.ProgrammingError):
                db.execute("SELECT 1")

    def test_replay_rejects_changed_retained_state(self):
        self.stage()
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("UPDATE events SET state='{}'")
        with self.assertRaises(ValueError):
            self.j.read()


    def test_apply_intent_retry_rejects_bool_int_type_confusion(self):
        self.j.apply_intent("stage-bool-check", {
            "kind": "stage", "actor": "operator", "release": B, "basis_points": 1,
        }, 100)
        with self.assertRaisesRegex(ValueError, "operation identity conflict"):
            self.j.apply_intent("stage-bool-check", {
                "kind": "stage", "actor": "operator", "release": B, "basis_points": True,
            }, 101)


if __name__ == "__main__":
    unittest.main()
