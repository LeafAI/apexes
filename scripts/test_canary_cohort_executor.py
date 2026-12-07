import hashlib
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

import canary_cohort_executor as executor
import canary_routing as routing
import canary_supervisor as supervisor
from canary_release import Journal, canonical, cohort, identity


class ShadowCohortExecutorTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.artifacts = self.root / "artifacts"
        self.artifacts.mkdir(mode=0o700)
        self.state_root = self.root / "state"
        self.state_root.mkdir(mode=0o700)
        self.work_root = self.root / "work"
        self.work_root.mkdir(mode=0o700)
        self.database = self.root / "policy.db"
        self.stable = self.make_release("stable")
        self.candidate = self.make_release("candidate")
        self.journal = Journal(self.database, self.stable)
        self.journal.apply("stage-candidate", {
            "kind": "stage", "generation": 0, "actor": "operator",
            "release": self.candidate, "basis_points": 1000,
        }, int(time.time()))
        self.manifest_path = self.root / "manifest.json"
        candidates = [f"session-{index}" for index in range(100)
                      if cohort(self.candidate, f"session-{index}", 1000)]
        stable = [f"session-{index}" for index in range(100)
                  if not cohort(self.candidate, f"session-{index}", 1000)]
        self.workloads = sorted(candidates[:2] + stable[:2])
        self.write_manifest()
        self.cohort_id = "cohort-2026-12-07"
        self.started = False

    def tearDown(self):
        if self.started:
            try:
                executor.stop_cohort(self.state_root, self.cohort_id)
            except (ValueError, OSError):
                pass

    def make_release(self, name):
        source = self.root / f"{name}.py"
        source.write_text(
            "#!/usr/bin/python3\n"
            "import json,os,subprocess,time\n"
            "descendant=subprocess.Popen(['/bin/sleep','60'])\n"
            "open('observed.json','w').write(json.dumps({'descendant_pid':descendant.pid,'env':{k:os.environ.get(k) for k in ('APEXES_CANARY_SHADOW_ONLY','APEXES_ORDERS_DISABLED','APEXES_LIVE_TRADING_DISABLED','APEXES_CANARY_FENCE','APEXES_CANARY_RELEASE_ID','APEXES_CANARY_WORKLOAD_ID')}}))\n"
            "while True: time.sleep(1)\n"
        )
        source.chmod(0o700)
        config_bytes = f"mode={name}\n".encode()
        artifact_bytes = source.read_bytes()
        selected = {
            "commit": ("a" if name == "stable" else "b") * 40,
            "artifact_sha256": hashlib.sha256(artifact_bytes).hexdigest(),
            "config_sha256": hashlib.sha256(config_bytes).hexdigest(),
        }
        directory = self.artifacts / identity(selected)
        directory.mkdir(mode=0o700)
        artifact = directory / "artifact"
        artifact.write_bytes(artifact_bytes)
        artifact.chmod(0o700)
        config = directory / "config"
        config.write_bytes(config_bytes)
        config.chmod(0o600)
        return selected

    def write_manifest(self):
        state = self.journal.read()
        manifest = {
            "schema_version": 1,
            "generation": state["generation"],
            "policy_state_sha256": routing.digest(canonical(state).encode()),
            "workloads": self.workloads,
            "shadow_only": True,
        }
        raw = canonical(manifest).encode()
        self.manifest_path.write_bytes(raw)
        self.manifest_path.chmod(0o600)
        self.manifest_sha256 = routing.digest(raw)

    def start(self):
        receipt = executor.start_cohort(
            self.database, self.stable, self.artifacts, self.manifest_path,
            self.manifest_sha256, self.state_root, self.work_root, self.cohort_id,
        )
        self.started = True
        return receipt

    def read_receipt(self):
        return executor.read_receipt(
            executor.receipt_path(self.state_root, self.cohort_id), self.cohort_id
        )

    def test_start_routes_each_workload_to_its_deterministic_shadow_release(self):
        receipt = self.start()
        expected = routing.assign(self.journal.read(), routing.read_manifest(
            self.manifest_path, self.manifest_sha256))
        self.assertEqual(receipt["phase"], "running")
        self.assertEqual(receipt["assignments_sha256"], expected["assignments_sha256"])
        self.assertEqual(receipt["candidate_count"], expected["candidate_count"])
        self.assertEqual(receipt["stable_count"] + receipt["candidate_count"], len(self.workloads))
        self.assertFalse(receipt["execution_authorized"])
        self.assertFalse(receipt["deployment_authorized"])
        for entry, assignment in zip(receipt["workloads"], expected["assignments"]):
            self.assertEqual(entry["workload_id"], assignment["workload_id"])
            self.assertEqual(entry["role"], assignment["role"])
            self.assertEqual(entry["release_id"], assignment["release_id"])
            key = executor.workload_key(entry["workload_id"])
            observed = self.work_root / self.cohort_id / key / "observed.json"
            deadline = time.monotonic() + 3
            child = None
            last_error = None
            while time.monotonic() < deadline:
                try:
                    child = json.loads(observed.read_text())
                    if type(child) is dict and type(child.get("env")) is dict:
                        break
                    last_error = "child observation is incomplete"
                except (OSError, json.JSONDecodeError) as error:
                    # The child creates the leaf before its write is complete.
                    last_error = f"{type(error).__name__}: {error}"
                child = None
                time.sleep(0.01)
            self.assertIsNotNone(child, f"child observation was not written: {last_error}")
            self.assertEqual(child["env"]["APEXES_CANARY_WORKLOAD_ID"], entry["workload_id"])
            self.assertEqual(child["env"]["APEXES_CANARY_RELEASE_ID"], entry["release_id"])
            self.assertEqual(child["env"]["APEXES_CANARY_SHADOW_ONLY"], "1")
            self.assertEqual(child["env"]["APEXES_ORDERS_DISABLED"], "1")
            self.assertEqual(child["env"]["APEXES_LIVE_TRADING_DISABLED"], "1")
        status = executor.status_cohort(
            self.state_root, self.cohort_id, self.database, self.stable
        )
        self.assertTrue(status["healthy"])
        self.assertTrue(status["policy_current"])
        self.assertTrue(all(item["receipt_matches"] and item["process_alive"]
                            for item in status["workloads"]))

    def test_stop_is_idempotent_and_stops_every_fenced_process_group(self):
        receipt = self.start()
        stopped = executor.stop_cohort(self.state_root, self.cohort_id)
        self.started = False
        self.assertEqual(stopped["phase"], "stopped")
        self.assertTrue(all(not item["started"] for item in stopped["workloads"]))
        self.assertTrue(all(item["stop_action"] in ("terminated", "killed", "already_stopped")
                            for item in stopped["workloads"]))
        repeated = executor.stop_cohort(self.state_root, self.cohort_id)
        self.assertEqual(repeated, stopped)
        for entry in receipt["workloads"]:
            self.assertFalse(supervisor.group_has_live_members(entry["process_group"]))

    def test_stable_only_policy_starts_only_stable_shadow_workloads(self):
        self.journal.apply("abort", {
            "kind": "rollback", "generation": 1, "actor": "operator",
            "reviewer": "reviewer", "target": self.stable,
        }, int(time.time()))
        self.write_manifest()
        receipt = self.start()
        self.assertEqual(receipt["candidate_count"], 0)
        self.assertEqual(receipt["stable_count"], len(self.workloads))
        self.assertTrue(all(item["role"] == "stable" for item in receipt["workloads"]))
        stopped = executor.stop_cohort(self.state_root, self.cohort_id)
        self.started = False
        self.assertEqual(stopped["phase"], "stopped")

    def test_stop_does_not_depend_on_work_directory_surviving(self):
        self.start()
        (self.work_root / self.cohort_id).rename(self.root / "work-renamed")
        stopped = executor.stop_cohort(self.state_root, self.cohort_id)
        self.started = False
        self.assertEqual(stopped["phase"], "stopped")

    def test_policy_change_marks_cohort_unhealthy_without_rerouting_live_processes(self):
        self.start()
        self.journal.apply("abort", {
            "kind": "rollback", "generation": 1, "actor": "operator",
            "reviewer": "reviewer", "target": self.stable,
        }, int(time.time()))
        status = executor.status_cohort(
            self.state_root, self.cohort_id, self.database, self.stable
        )
        self.assertFalse(status["policy_current"])
        self.assertFalse(status["healthy"])
        self.assertTrue(all(item["process_alive"] for item in status["workloads"]))
        stopped = executor.stop_cohort(self.state_root, self.cohort_id)
        self.started = False
        self.assertEqual(stopped["phase"], "stopped")

    def test_manifest_mutation_after_first_start_rolls_back_all_started_processes(self):
        original = supervisor.start

        def mutate_after_start(*args, **kwargs):
            result = original(*args, **kwargs)
            self.manifest_path.write_bytes(self.manifest_path.read_bytes() + b" ")
            return result

        with patch.object(executor.supervisor, "start", side_effect=mutate_after_start):
            with self.assertRaisesRegex(ValueError, "manifest identity changed"):
                self.start()
        receipt = self.read_receipt()
        self.assertEqual(receipt["phase"], "failed")
        self.assertFalse(any(item["started"] for item in receipt["workloads"]))
        self.assertFalse(receipt["stop_errors"])
        self.started = False

    def test_policy_change_after_first_start_rolls_back_partial_cohort(self):
        original = supervisor.start
        changed = False

        def change_policy_after_start(*args, **kwargs):
            nonlocal changed
            result = original(*args, **kwargs)
            if not changed:
                changed = True
                self.journal.apply("abort", {
                    "kind": "rollback", "generation": 1, "actor": "operator",
                    "reviewer": "reviewer", "target": self.stable,
                }, int(time.time()))
            return result

        with patch.object(executor.supervisor, "start", side_effect=change_policy_after_start):
            with self.assertRaisesRegex(ValueError, "policy changed during cohort startup"):
                self.start()
        receipt = self.read_receipt()
        self.assertEqual(receipt["phase"], "failed")
        self.assertFalse(any(item["started"] for item in receipt["workloads"]))
        self.started = False

    def test_mismatched_supervisor_return_is_recorded_then_rolled_back(self):
        original = supervisor.start

        def return_wrong_release(*args, **kwargs):
            result = original(*args, **kwargs)
            result["state"] = dict(result["state"], release_id="f" * 64)
            return result

        with patch.object(executor.supervisor, "start", side_effect=return_wrong_release):
            with self.assertRaisesRegex(ValueError, "different release"):
                self.start()
        receipt = self.read_receipt()
        self.assertEqual(receipt["phase"], "failed")
        self.assertFalse(any(item["started"] for item in receipt["workloads"]))
        self.assertFalse(receipt["stop_errors"])
        self.started = False

    def test_partial_start_failure_stops_previously_started_children(self):
        original = supervisor.start
        calls = 0

        def fail_second(*args, **kwargs):
            nonlocal calls
            calls += 1
            if calls == 2:
                raise OSError("simulated launch failure")
            return original(*args, **kwargs)

        with patch.object(executor.supervisor, "start", side_effect=fail_second):
            with self.assertRaisesRegex(OSError, "simulated launch failure"):
                self.start()
        receipt = self.read_receipt()
        self.assertEqual(receipt["phase"], "failed")
        self.assertFalse(any(item["started"] for item in receipt["workloads"]))
        self.started = False

    def test_missing_supervisor_state_never_claims_a_running_process_is_stopped(self):
        receipt = self.start()
        entry = receipt["workloads"][0]
        state_path, _lock_path, _workdir = executor.workload_paths(
            self.state_root / self.cohort_id, self.work_root / self.cohort_id,
            entry["workload_id"],
        )
        backup = state_path.read_bytes()
        state_path.unlink()
        partial = executor.stop_cohort(self.state_root, self.cohort_id)
        self.assertEqual(partial["phase"], "partial-stop")
        self.assertTrue(partial["workloads"][0]["started"])
        state_path.write_bytes(backup)
        state_path.chmod(0o600)
        stopped = executor.stop_cohort(self.state_root, self.cohort_id)
        self.started = False
        self.assertEqual(stopped["phase"], "stopped")

    def test_stopped_state_with_live_process_group_is_not_trusted(self):
        receipt = self.start()
        entry = receipt["workloads"][0]
        state_path, _lock_path, _workdir = executor.workload_paths(
            self.state_root / self.cohort_id, self.work_root / self.cohort_id,
            entry["workload_id"],
        )
        backup = state_path.read_bytes()
        supervisor.write_state(state_path, supervisor.initial_state())
        partial = executor.stop_cohort(self.state_root, self.cohort_id)
        self.assertEqual(partial["phase"], "partial-stop")
        self.assertTrue(partial["workloads"][0]["started"])
        state_path.write_bytes(backup)
        state_path.chmod(0o600)
        stopped = executor.stop_cohort(self.state_root, self.cohort_id)
        self.started = False
        self.assertEqual(stopped["phase"], "stopped")

    def test_stale_manifest_and_oversized_cohort_refuse_before_launch(self):
        original_digest = self.manifest_sha256
        self.manifest_path.write_bytes(self.manifest_path.read_bytes() + b" ")
        with self.assertRaisesRegex(ValueError, "manifest digest mismatch"):
            executor.start_cohort(
                self.database, self.stable, self.artifacts, self.manifest_path,
                original_digest, self.state_root, self.work_root, self.cohort_id,
            )
        self.assertFalse((self.state_root / self.cohort_id).exists())
        self.write_manifest()
        with patch.object(executor, "MAX_EXECUTORS", 2):
            with self.assertRaisesRegex(ValueError, "limited to 2 workloads"):
                self.start()
        self.assertFalse((self.state_root / self.cohort_id).exists())

    def test_reused_cohort_id_and_tampered_receipt_are_refused(self):
        self.start()
        with self.assertRaises(FileExistsError):
            executor.start_cohort(
                self.database, self.stable, self.artifacts, self.manifest_path,
                self.manifest_sha256, self.state_root, self.work_root, self.cohort_id,
            )
        executor.stop_cohort(self.state_root, self.cohort_id)
        self.started = False
        path = executor.receipt_path(self.state_root, self.cohort_id)
        path.write_bytes(path.read_bytes() + b" ")
        with self.assertRaisesRegex(ValueError, "not canonical"):
            executor.status_cohort(self.state_root, self.cohort_id)

    def test_receipt_symlink_and_hardlink_are_refused(self):
        self.start()
        executor.stop_cohort(self.state_root, self.cohort_id)
        self.started = False
        path = executor.receipt_path(self.state_root, self.cohort_id)
        original = path.read_bytes()
        alias = self.root / "receipt-alias"
        os.link(path, alias)
        with self.assertRaisesRegex(ValueError, "bounded private regular file"):
            self.read_receipt()
        alias.unlink()
        path.unlink()
        path.symlink_to(self.root / "elsewhere")
        with self.assertRaises((OSError, ValueError)):
            self.read_receipt()
        path.unlink()
        path.write_bytes(original)
        path.chmod(0o600)

    def test_receipt_refuses_a_validly_encoded_but_inconsistent_assignment_digest(self):
        self.start()
        receipt = self.read_receipt()
        receipt["assignments_sha256"] = "f" * 64
        with self.assertRaisesRegex(ValueError, "assignment digest mismatch"):
            executor.validate_receipt(receipt, self.cohort_id)

    def test_cli_stop_and_status_need_no_work_root(self):
        self.start()
        script = Path(executor.__file__)
        common = [sys.executable, str(script), "--state-root", str(self.state_root),
                  "--cohort-id", self.cohort_id]
        genesis = self.root / "genesis.json"
        genesis.write_text(canonical(self.stable))
        status = subprocess.run(
            common + ["status", "--database", str(self.database), "--genesis-release", str(genesis)],
            capture_output=True, check=True, timeout=10,
        )
        self.assertTrue(json.loads(status.stdout)["healthy"])
        stopped = subprocess.run(common + ["stop"], capture_output=True, check=True, timeout=10)
        self.assertEqual(json.loads(stopped.stdout)["phase"], "stopped")
        self.started = False

    def test_cli_does_not_expose_live_or_order_enable_modes(self):
        result = subprocess.run(
            [sys.executable, str(Path(executor.__file__)), "--help"],
            capture_output=True, check=True, timeout=5,
        )
        help_text = result.stdout.decode()
        self.assertNotIn("--live", help_text)
        self.assertNotIn("--orders-enabled", help_text)

    def test_receipt_refuses_live_execution_authorization(self):
        self.start()
        receipt = self.read_receipt()
        receipt["execution_authorized"] = True
        with self.assertRaisesRegex(ValueError, "only supports unauthorized shadow workloads"):
            executor.validate_receipt(receipt, self.cohort_id)


if __name__ == "__main__":
    unittest.main()
