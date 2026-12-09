import hashlib
import json
import os
from pathlib import Path
import signal
import stat
import tempfile
import time
import unittest
from unittest.mock import patch

import canary_supervisor as supervisor
from canary_release import Journal, canonical, identity


class ChildIdentityTests(unittest.TestCase):
    def test_waits_for_child_session_without_releasing_gate(self):
        with patch.object(supervisor, "process_start_identity", return_value="kernel-token"), \
             patch.object(supervisor.os, "getpgid", side_effect=[19, 42]), \
             patch.object(supervisor, "process_is_zombie", return_value=False), \
             patch.object(supervisor.time, "sleep") as sleep:
            self.assertEqual(supervisor.await_child_identity(42), "kernel-token")
            sleep.assert_called_once()

    def test_refuses_child_that_never_establishes_session(self):
        with patch.object(supervisor, "process_start_identity", return_value="kernel-token"), \
             patch.object(supervisor.os, "getpgid", return_value=19), \
             patch.object(supervisor, "process_is_zombie", return_value=False):
            with self.assertRaisesRegex(ValueError, "cannot establish child process identity"):
                supervisor.await_child_identity(42, timeout=0)

    def test_refuses_exited_or_zombie_child(self):
        with patch.object(supervisor, "process_start_identity", return_value="kernel-token"), \
             patch.object(supervisor.os, "getpgid", side_effect=ProcessLookupError):
            with self.assertRaises(ValueError):
                supervisor.await_child_identity(42)
        with patch.object(supervisor, "process_start_identity", return_value="kernel-token"), \
             patch.object(supervisor.os, "getpgid", return_value=42), \
             patch.object(supervisor, "process_is_zombie", return_value=True):
            with self.assertRaises(ValueError):
                supervisor.await_child_identity(42)


class ShadowSupervisorTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.addCleanup(self.cleanup_process)
        self.root = Path(self.temp.name)
        self.artifacts = self.root / "artifacts"
        self.artifacts.mkdir(mode=0o700)
        self.workdir = self.root / "work"
        self.workdir.mkdir(mode=0o700)
        self.database = self.root / "policy.db"
        self.state = self.root / "supervisor.json"
        self.lock = self.root / "supervisor.lock"
        self.stable = self.make_release("stable")
        self.candidate = self.make_release("candidate")
        self.journal = Journal(self.database, self.stable)
        self.journal.apply("stage-candidate", {
            "kind": "stage", "generation": 0, "actor": "operator",
            "release": self.candidate, "basis_points": 250,
        }, int(time.time()))
        self.running = None

    def cleanup_process(self):
        if self.running is not None:
            try:
                supervisor.stop(self.state, self.lock)
            except (ValueError, OSError):
                pass
            self.running = None

    def make_release(self, name):
        source = self.root / f"{name}.py"
        source.write_text(
            "#!/usr/bin/python3\n"
            "import json,os,subprocess,sys,time\n"
            "descendant=subprocess.Popen(['/bin/sleep','60'])\n"
            "open('observed.json','w').write(json.dumps({'descendant_pid':descendant.pid,'argv':sys.argv,'env':{k:os.environ.get(k) for k in ('APEXES_CANARY_SHADOW_ONLY','APEXES_ORDERS_DISABLED','APEXES_LIVE_TRADING_DISABLED','APEXES_CANARY_FENCE','APEXES_CANARY_RELEASE_ID','APEXES_CANARY_WORKLOAD_ID')},'env_names':sorted(os.environ)}))\n"
            "while True: time.sleep(1)\n"
        )
        source.chmod(0o700)
        config_bytes = (f"mode={name}\n").encode()
        artifact_bytes = source.read_bytes()
        selected = {"commit": ("a" if name == "stable" else "b") * 40,
                    "artifact_sha256": hashlib.sha256(artifact_bytes).hexdigest(),
                    "config_sha256": hashlib.sha256(config_bytes).hexdigest()}
        directory = self.artifacts / identity(selected)
        directory.mkdir(mode=0o700)
        artifact = directory / "artifact"
        artifact.write_bytes(artifact_bytes)
        artifact.chmod(0o700)
        config = directory / "config"
        config.write_bytes(config_bytes)
        config.chmod(0o600)
        return selected

    def start(self, role="candidate"):
        result = supervisor.start(self.database, self.stable, self.artifacts,
                                  self.state, self.lock, self.workdir, role)
        self.running = result["state"]
        return result

    def test_start_is_shadow_only_fenced_and_byte_verified(self):
        result = self.start()
        state = result["state"]
        self.assertEqual(state["phase"], "running")
        self.assertEqual(state["fence"], 1)
        self.assertEqual(state["release_id"], identity(self.candidate))
        self.assertTrue(supervisor.process_matches(state))
        deadline = time.monotonic() + 2
        observed = self.workdir / "observed.json"
        while not observed.exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        value = json.loads(observed.read_text())
        self.assertEqual(value["argv"][-2:], ["--shadow-only", "--orders-disabled"])
        self.assertEqual(value["env"]["APEXES_CANARY_SHADOW_ONLY"], "1")
        self.assertEqual(value["env"]["APEXES_ORDERS_DISABLED"], "1")
        self.assertEqual(value["env"]["APEXES_LIVE_TRADING_DISABLED"], "1")
        self.assertEqual(value["env"]["APEXES_CANARY_FENCE"], "1")
        self.assertEqual(value["env"]["APEXES_CANARY_RELEASE_ID"], identity(self.candidate))
        self.assertFalse(result["deployment_authorized"])

    def test_expected_policy_mismatch_refuses_before_stopping_running_shadow(self):
        self.start()
        original = supervisor.read_state(self.state)
        expected = Journal.inspect_existing(self.database, self.stable)
        changed = dict(expected, generation=expected["generation"] + 1)
        with self.assertRaisesRegex(ValueError, "policy changed before fenced shadow switch"):
            supervisor.switch_shadow(
                self.database, self.stable, self.artifacts, self.state, self.lock,
                self.workdir, "stable", expected_policy=changed,
            )
        current = supervisor.status(self.state, self.lock)
        self.assertTrue(current["process_alive"])
        self.assertEqual(current["state"]["fence"], original["fence"])
        self.assertEqual(current["state"]["release_id"], original["release_id"])


    def test_selected_trust_gate_refuses_unsigned_abort_before_stopping_child(self):
        selected = {"namespace": "shadow-eu", "registry_sha256": "a" * 64}
        started = supervisor.start(
            self.database, self.stable, self.artifacts, self.state,
            self.lock, self.workdir, "stable", selected_approval=selected,
        )
        self.running = started["state"]
        expected = Journal.inspect_existing(self.database, self.stable)
        self.journal.apply_intent("unsigned-abort", {
            "kind": "rollback", "actor": "operator", "reviewer": "reviewer",
        }, int(time.time()))
        for expected_policy in (None, expected):
            with self.subTest(expected_policy=expected_policy):
                with self.assertRaisesRegex(ValueError, "lacks independently verified approval"):
                    supervisor.switch_shadow(
                        self.database, self.stable, self.artifacts,
                        self.state, self.lock, self.workdir, "stable",
                        expected_policy=expected_policy, selected_approval=selected,
                        expected_process=supervisor.selected_process(self.running),
                    )
                current = supervisor.status(self.state, self.lock)
                self.assertTrue(current["process_alive"])
                self.assertEqual(current["state"], self.running)

    def test_selected_trust_gate_is_checked_again_before_child_can_exec(self):
        selected = {"namespace": "shadow-eu", "registry_sha256": "a" * 64}
        expected = Journal.inspect_existing(self.database, self.stable)
        def inject_unsigned_abort(starting):
            self.assertEqual(starting["phase"], "starting")
            self.assertFalse((self.workdir / "observed.json").exists())
            self.journal.apply_intent("unsigned-abort", {
                "kind": "rollback", "actor": "operator", "reviewer": "reviewer",
            }, int(time.time()))
        with self.assertRaisesRegex(ValueError, "lacks independently verified approval"):
            supervisor.start(
                self.database, self.stable, self.artifacts,
                self.state, self.lock, self.workdir, "stable",
                expected_policy=expected, selected_approval=selected,
                before_release=inject_unsigned_abort,
            )
        self.assertFalse((self.workdir / "observed.json").exists())
        state = supervisor.read_state(self.state)
        self.assertEqual(state["phase"], "stopped")
        self.assertEqual(state["fence"], 1)

    def test_selected_trust_gate_refuses_preexisting_unsigned_policy_before_fork(self):
        selected = {"namespace": "shadow-eu", "registry_sha256": "a" * 64}
        self.journal.apply_intent("unsigned-abort", {
            "kind": "rollback", "actor": "operator", "reviewer": "reviewer",
        }, int(time.time()))
        with patch.object(supervisor, "launch_shadow") as launch:
            with self.assertRaisesRegex(ValueError, "lacks independently verified approval"):
                supervisor.start(
                    self.database, self.stable, self.artifacts,
                    self.state, self.lock, self.workdir, "stable",
                    selected_approval=selected,
                )
            launch.assert_not_called()
        self.assertEqual(supervisor.read_state(self.state), supervisor.initial_state())

    def test_shadow_child_uses_a_minimal_environment_without_inherited_credentials_or_proxies(self):
        injected = {
            "HTTP_PROXY": "http://proxy.invalid:8080",
            "HTTPS_PROXY": "http://proxy.invalid:8080",
            "ALL_PROXY": "socks5://proxy.invalid:1080",
            "APEXES_BINANCE_TESTNET_API_KEY": "testnet-key-must-not-leak",
            "APEXES_BINANCE_TESTNET_API_SECRET": "testnet-secret-must-not-leak",
            "AWS_SECRET_ACCESS_KEY": "cloud-secret-must-not-leak",
        }
        with patch.dict(os.environ, injected, clear=False):
            result = self.start()
        self.running = result["state"]
        observed = self.workdir / "observed.json"
        deadline = time.monotonic() + 2
        while not observed.exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        value = json.loads(observed.read_text())
        names = set(value["env_names"])
        required = {
            "PATH",
            "HOME",
            "LANG",
            "APEXES_CANARY_SHADOW_ONLY",
            "APEXES_ORDERS_DISABLED",
            "APEXES_LIVE_TRADING_DISABLED",
            "APEXES_CANARY_FENCE",
            "APEXES_CANARY_RELEASE_ID",
            "APEXES_CANARY_CONFIG",
        }
        self.assertTrue(required.issubset(names))
        for name in injected:
            self.assertNotIn(name, names)
        self.assertEqual(value["env"]["APEXES_ORDERS_DISABLED"], "1")
        self.assertEqual(value["env"]["APEXES_LIVE_TRADING_DISABLED"], "1")

    def test_start_binds_a_valid_workload_identity_to_the_shadow_child(self):
        result = supervisor.start(
            self.database, self.stable, self.artifacts, self.state, self.lock,
            self.workdir, "candidate", "workload-42",
        )
        self.running = result["state"]
        observed = self.workdir / "observed.json"
        deadline = time.monotonic() + 2
        while not observed.exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        value = json.loads(observed.read_text())
        self.assertEqual(value["env"]["APEXES_CANARY_WORKLOAD_ID"], "workload-42")
        self.assertEqual(value["env"]["APEXES_CANARY_SHADOW_ONLY"], "1")
        self.assertEqual(value["env"]["APEXES_ORDERS_DISABLED"], "1")

    def test_start_refuses_path_like_workload_identity_before_fork(self):
        with self.assertRaisesRegex(ValueError, "invalid shadow workload identity"):
            supervisor.start(
                self.database, self.stable, self.artifacts, self.state, self.lock,
                self.workdir, "candidate", "../live-orders",
            )
        self.assertFalse(self.state.exists())

    def test_stop_is_idempotent_and_preserves_fencing_generation(self):
        self.start()
        stopped = supervisor.stop(self.state, self.lock)
        self.running = None
        self.assertEqual(stopped["state"]["phase"], "stopped")
        self.assertEqual(stopped["state"]["fence"], 1)
        self.assertTrue(stopped["stop_action"] in ("terminated", "killed"))
        again = supervisor.stop(self.state, self.lock)
        self.assertTrue(again["already_stopped"])
        self.assertEqual(again["state"]["fence"], 1)

    def test_stop_terminates_descendants_in_the_fenced_process_group(self):
        self.start()
        observed = self.workdir / "observed.json"
        deadline = time.monotonic() + 2
        while not observed.exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        child_pid = json.loads(observed.read_text())["descendant_pid"]
        pgid = self.running["process_group"]
        supervisor.stop(self.state, self.lock)
        self.running = None
        self.assertFalse(supervisor.group_has_live_members(pgid))
        self.assertTrue(supervisor.process_start_identity(child_pid) is None
                        or supervisor.process_is_zombie(child_pid))

    def test_next_start_advances_fencing_generation(self):
        self.start()
        supervisor.stop(self.state, self.lock)
        self.running = None
        second = self.start("stable")
        self.assertEqual(second["state"]["fence"], 2)
        self.assertEqual(second["state"]["release_id"], identity(self.stable))

    def test_refuses_concurrent_start_and_exposes_live_process_status(self):
        self.start()
        with self.assertRaisesRegex(ValueError, "already recorded"):
            self.start()
        status = supervisor.status(self.state, self.lock)
        self.assertTrue(status["process_alive"])
        self.assertEqual(status["state"]["pid"], self.running["pid"])

    def test_switch_shadow_restarts_selected_role_under_a_new_fence(self):
        first = self.start()
        old_pid = first["state"]["pid"]
        switched = supervisor.switch_shadow(self.database, self.stable, self.artifacts,
                                            self.state, self.lock, self.workdir, "stable")
        self.running = switched["state"]
        self.assertEqual(switched["state"]["phase"], "running")
        self.assertEqual(switched["state"]["fence"], 2)
        self.assertEqual(switched["state"]["release_id"], identity(self.stable))
        self.assertTrue(supervisor.process_matches(switched["state"]))
        self.assertTrue(supervisor.wait_process_exit(old_pid, 1))

    def test_switch_shadow_preserves_running_process_when_target_artifact_is_invalid(self):
        first = self.start()
        self.running = first["state"]
        config_path = self.artifacts / identity(self.stable) / "config"
        config_path.write_bytes(b"tampered-config")
        with self.assertRaisesRegex(ValueError, "release digest mismatch"):
            supervisor.switch_shadow(self.database, self.stable, self.artifacts,
                                     self.state, self.lock, self.workdir, "stable")
        current = supervisor.read_state(self.state)
        self.assertEqual(current, first["state"])
        self.assertTrue(supervisor.process_matches(current))

    def test_policy_change_before_exec_closes_start_gate_and_clears_state(self):
        policy = self.journal.read()
        changed = dict(policy, generation=policy["generation"] + 1)
        with patch.object(supervisor.Journal, "inspect_existing", side_effect=[policy, changed]):
            with self.assertRaisesRegex(ValueError, "policy changed"):
                self.start()
        self.assertEqual(supervisor.read_state(self.state)["phase"], "stopped")

    def test_recovery_clears_stale_pid_without_signalling_reused_process(self):
        self.start()
        state = supervisor.read_state(self.state)
        state["process_start"] = "not-the-same-process"
        supervisor.write_state(self.state, state)
        result = supervisor.recover(self.state, self.lock)
        self.assertTrue(result["stale_process_cleared"])
        self.assertEqual(result["state"]["phase"], "stopped")
        self.assertEqual(result["state"]["fence"], 1)
        # The still-running process was not signalled; restore the exact record
        # only for fixture cleanup, then stop it through the ordinary path.
        supervisor.write_state(self.state, self.running)

    def test_recovery_refuses_a_live_matching_process(self):
        self.start()
        with self.assertRaisesRegex(ValueError, "still alive"):
            supervisor.recover(self.state, self.lock)

    def test_refuses_process_identity_mismatch_without_signalling(self):
        self.start()
        state = supervisor.read_state(self.state)
        state["process_start"] = "not-the-same-process"
        supervisor.write_state(self.state, state)
        with self.assertRaisesRegex(ValueError, "absent or has been replaced"):
            supervisor.stop(self.state, self.lock)
        self.assertTrue(supervisor.process_matches(self.running))

    def test_refuses_missing_candidate_and_unverified_artifact(self):
        with self.assertRaisesRegex(ValueError, "only stable or candidate"):
            supervisor.select_release(self.journal.read(), "previous")
        directory = self.artifacts / identity(self.candidate)
        (directory / "artifact").write_text("#!/bin/sh\nexit 0\n")
        with self.assertRaisesRegex(ValueError, "digest mismatch"):
            self.start()
        self.assertFalse(self.state.exists())

    def test_refuses_non_private_workdir(self):
        self.workdir.chmod(0o755)
        with self.assertRaisesRegex(ValueError, "private owner directory"):
            self.start()
        self.assertFalse(self.state.exists())

    def test_refuses_symlink_state_and_state_hardlink(self):
        target = self.root / "target"
        target.write_text(canonical(supervisor.initial_state()))
        target.chmod(0o600)
        self.state.symlink_to(target)
        with self.assertRaises((ValueError, OSError)):
            supervisor.read_state(self.state)
        self.state.unlink()
        self.state.write_bytes(canonical(supervisor.initial_state()).encode())
        self.state.chmod(0o600)
        alias = self.root / "alias"
        os.link(self.state, alias)
        with self.assertRaisesRegex(ValueError, "singly-linked"):
            supervisor.read_state(self.state)

    def test_state_schema_rejects_extra_or_inconsistent_process_fields(self):
        state = supervisor.initial_state()
        state["extra"] = True
        with self.assertRaisesRegex(ValueError, "invalid supervisor state fields"):
            supervisor.validate_state(state)
        state = supervisor.initial_state()
        state.update(phase="running", release_id="a" * 64, pid=1234,
                     process_start="token", process_group=1235, started_at=1)
        with self.assertRaisesRegex(ValueError, "invalid process identity"):
            supervisor.validate_state(state)

    def test_lock_excludes_a_second_mutating_operator(self):
        with supervisor.SupervisorLock(self.lock):
            with self.assertRaisesRegex(ValueError, "another supervisor operation"):
                supervisor.status(self.state, self.lock)

    def test_status_of_stale_pid_does_not_claim_process_is_alive(self):
        self.start()
        state = supervisor.read_state(self.state)
        state["process_start"] = "stale-start-token"
        supervisor.write_state(self.state, state)
        self.assertFalse(supervisor.status(self.state, self.lock)["process_alive"])

    def test_atomic_state_write_is_canonical_and_private(self):
        state = supervisor.initial_state()
        state["fence"] = 9
        supervisor.write_state(self.state, state)
        self.assertEqual(self.state.read_bytes(), canonical(state).encode())
        self.assertEqual(stat.S_IMODE(self.state.stat().st_mode), 0o600)
        self.assertEqual(supervisor.read_state(self.state), state)

    def test_rejects_fence_overflow(self):
        state = supervisor.initial_state()
        state["fence"] = 2**63 - 1
        supervisor.write_state(self.state, state)
        with self.assertRaisesRegex(ValueError, "fencing generation exhausted"):
            self.start()


if __name__ == "__main__":
    unittest.main()
