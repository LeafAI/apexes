"""Exact process selections prevent stale local controllers from signalling successors."""
import hashlib
from pathlib import Path
import subprocess
import sys
import threading
import unittest
from unittest.mock import patch

import canary_audit as audit
import canary_cohort_executor as cohort
import canary_supervisor as supervisor
import canary_systemd_service as service
import test_canary_cohort_executor as cohort_fixture
import test_canary_supervisor as process_fixture
import test_canary_systemd_service as service_fixture


class SelectedProcessTests(unittest.TestCase):
    def setUp(self):
        self.f = process_fixture.ShadowSupervisorTests()
        self.addCleanup(self.f.doCleanups)
        self.f.setUp()

    def selected(self):
        return supervisor.selected_process(self.f.start()["state"])

    def stop(self, selection):
        return supervisor.stop(self.f.state, self.f.lock, expected_process=selection)

    def switch(self, selection, role="stable"):
        return supervisor.switch_shadow(
            self.f.database, self.f.stable, self.f.artifacts, self.f.state,
            self.f.lock, self.f.workdir, role, expected_process=selection)

    def assert_running(self, selection):
        result = supervisor.status(self.f.state, self.f.lock)
        self.assertTrue(result["process_alive"])
        self.assertTrue(supervisor.process_selection_matches(result["state"], selection))

    def replace(self, first):
        self.stop(first)
        return supervisor.selected_process(self.f.start("stable")["state"])

    def test_stale_stop_cannot_signal_or_mutate_replacement(self):
        first = self.selected()
        second = self.replace(first)
        before = self.f.state.read_bytes()
        with patch.object(supervisor, "terminate_group") as terminate:
            with self.assertRaisesRegex(ValueError, "fence changed"):
                self.stop(first)
            terminate.assert_not_called()
        self.assertEqual(self.f.state.read_bytes(), before)
        self.assert_running(second)
        self.stop(second)

    def test_stale_switch_cannot_signal_or_launch_replacement(self):
        first = self.selected()
        second = self.replace(first)
        before = self.f.state.read_bytes()
        with patch.object(supervisor, "terminate_group") as terminate, \
                patch.object(supervisor, "launch_shadow") as launch:
            with self.assertRaisesRegex(ValueError, "fence changed"):
                self.switch(first)
            terminate.assert_not_called()
            launch.assert_not_called()
        self.assertEqual(self.f.state.read_bytes(), before)
        self.assert_running(second)
        self.stop(second)

    def test_equal_fence_alone_is_not_process_identity(self):
        original = self.selected()
        before = self.f.state.read_bytes()
        for change in (
            {"release_id": "0" * 64},
            {"pid": original["pid"] + 1, "process_group": original["pid"] + 1},
            {"process_start": "different-kernel-start"},
        ):
            altered = original | change
            with self.subTest(change=change), patch.object(supervisor, "terminate_group") as terminate:
                with self.assertRaisesRegex(ValueError, "identity changed"):
                    self.stop(altered)
                with self.assertRaisesRegex(ValueError, "identity changed"):
                    self.switch(altered)
                terminate.assert_not_called()
            self.assertEqual(self.f.state.read_bytes(), before)
            self.assert_running(original)
        self.stop(original)

    def test_invalid_selection_never_falls_back_to_unselected_stop(self):
        original = self.selected()
        for change in (
            {"fence": True}, {"fence": 0}, {"fence": 2**63},
            {"release_id": "invalid"}, {"pid": True}, {"pid": 1},
            {"process_group": True}, {"process_group": 0},
            {"process_start": ""}, {"process_start": "x" * 257},
        ):
            with self.subTest(change=change), patch.object(supervisor, "terminate_group") as terminate:
                with self.assertRaises(ValueError):
                    self.stop(original | change)
                terminate.assert_not_called()
        for key in original:
            altered = dict(original)
            del altered[key]
            with self.assertRaises(ValueError):
                self.stop(altered)
        self.assert_running(original)
        self.stop(original)

    def test_selected_stop_idempotent_only_with_same_fence_and_empty_group(self):
        first = self.selected()
        result = self.stop(first)
        self.assertEqual(result["state"]["fence"], first["fence"])
        self.assertTrue(self.stop(first)["already_stopped"])
        with patch.object(supervisor, "group_has_live_members", return_value=True):
            with self.assertRaisesRegex(ValueError, "not verified absent"):
                self.stop(first)
        with self.assertRaises(ValueError):
            self.switch(first)
        second = supervisor.selected_process(self.f.start()["state"])
        self.assertGreater(second["fence"], first["fence"])
        self.stop(second)
        with self.assertRaisesRegex(ValueError, "fence changed"):
            self.stop(first)

    def test_selected_switch_advances_owned_identity(self):
        first = self.selected()
        result = self.switch(first)
        second = supervisor.selected_process(result["state"])
        self.assertGreater(second["fence"], first["fence"])
        self.assertFalse(result["deployment_authorized"])
        self.assert_running(second)
        with self.assertRaises(ValueError):
            self.stop(first)
        self.stop(second)

    def test_missing_state_is_not_acknowledgement_of_selected_stop(self):
        first = self.selected()
        original = self.f.state.read_bytes()
        self.f.state.unlink()
        try:
            with patch.object(supervisor, "terminate_group") as terminate:
                with self.assertRaisesRegex(ValueError, "fence changed"):
                    self.stop(first)
                terminate.assert_not_called()
            self.assertFalse(self.f.state.exists())
        finally:
            self.f.state.write_bytes(original)
            self.f.state.chmod(0o600)
        self.assert_running(first)
        self.stop(first)

    def test_lock_conflict_refuses_selected_mutation_before_signal(self):
        first = self.selected()
        with supervisor.SupervisorLock(self.f.lock), patch.object(supervisor, "terminate_group") as terminate:
            with self.assertRaisesRegex(ValueError, "another supervisor operation"):
                self.stop(first)
            with self.assertRaisesRegex(ValueError, "another supervisor operation"):
                self.switch(first)
            terminate.assert_not_called()
        self.assert_running(first)
        self.stop(first)

    def command(self):
        genesis = self.f.root / "genesis.json"
        genesis.write_bytes(supervisor.canonical(self.f.stable).encode())
        return [
            sys.executable, "-B", str(Path(supervisor.__file__).resolve()),
            "--database", str(self.f.database), "--genesis-release", str(genesis),
            "--artifact-root", str(self.f.artifacts), "--state", str(self.f.state),
            "--lock", str(self.f.lock), "--workdir", str(self.f.workdir),
        ]

    def test_cli_selected_stop_wrong_pin_incomplete_and_stale_refuse(self):
        first = self.selected()
        path = self.f.root / "selected.json"
        raw = audit.canonical(first)
        path.write_bytes(raw)
        pin = hashlib.sha256(raw).hexdigest()
        second = self.replace(first)
        cmd = self.command() + ["stop-shadow"]
        for flags in (
            ["--expected-process", str(path)],
            ["--expected-process-sha256", pin],
            ["--expected-process", str(path), "--expected-process-sha256", "f" * 64],
            ["--expected-process", str(path), "--expected-process-sha256", pin],
        ):
            result = subprocess.run(cmd + flags, capture_output=True, timeout=10)
            self.assertEqual(result.returncode, 1)
            self.assertEqual(result.stdout, b"")
            self.assert_running(second)
        raw = audit.canonical(second)
        path.write_bytes(raw)
        pin = hashlib.sha256(raw).hexdigest()
        result = subprocess.run(cmd + ["--expected-process", str(path),
            "--expected-process-sha256", pin], capture_output=True, timeout=10, check=True)
        self.assertIn(b'"deployment_authorized":false', result.stdout.replace(b" ", b""))
        self.assertEqual(supervisor.read_state(self.f.state)["phase"], "stopped")

    def test_cli_selected_switch_and_noncanonical_selection_refusal(self):
        first = self.selected()
        path = self.f.root / "selected.json"
        raw = audit.canonical(first)
        cmd = self.command() + ["switch-shadow", "--role", "stable", "--expected-process", str(path)]
        for altered in (raw + b" ", audit.canonical(first | {"extra": True}),
                        b'{"fence":1,"fence":1}'):
            path.write_bytes(altered)
            result = subprocess.run(cmd + ["--expected-process-sha256", hashlib.sha256(altered).hexdigest()],
                                    capture_output=True, timeout=10)
            self.assertEqual(result.returncode, 1)
            self.assert_running(first)
        path.write_bytes(raw)
        result = subprocess.run(cmd + ["--expected-process-sha256", hashlib.sha256(raw).hexdigest()],
                                capture_output=True, timeout=10, check=True)
        second = supervisor.selected_process(audit.parse(result.stdout)["state"])
        self.assertGreater(second["fence"], first["fence"])
        self.assert_running(second)
        self.stop(second)


class CohortReplacementRaceTests(unittest.TestCase):
    def setUp(self):
        self.f = cohort_fixture.ShadowCohortExecutorTests()
        self.addCleanup(self.f.doCleanups)
        self.addCleanup(self.f.tearDown)
        self.f.setUp()

    def test_replacement_between_cohort_selection_and_mutation_survives(self):
        receipt = self.f.start()
        entry = receipt["workloads"][-1]
        state, lock, work = cohort.workload_paths(
            self.f.state_root / self.f.cohort_id, self.f.work_root / self.f.cohort_id,
            entry["workload_id"])
        original = supervisor.stop
        replacement = None

        def race(state_path, lock_path, **kwargs):
            nonlocal replacement
            if state_path == state and replacement is None:
                original(state, lock, expected_process=supervisor.selected_process(entry))
                result = supervisor.start(
                    self.f.database, self.f.stable, self.f.artifacts, state, lock, work,
                    entry["role"], entry["workload_id"])
                replacement = supervisor.selected_process(result["state"])
            return original(state_path, lock_path, **kwargs)

        try:
            with patch.object(supervisor, "stop", side_effect=race):
                stopped = cohort.stop_cohort(self.f.state_root, self.f.cohort_id)
            self.assertEqual(stopped["phase"], "partial-stop")
            self.assertTrue(stopped["workloads"][-1]["started"])
            self.assertFalse(any(row["started"] for row in stopped["workloads"][:-1]))
            self.assertTrue(stopped["stop_errors"])
            observed = supervisor.status(state, lock)
            self.assertTrue(observed["process_alive"])
            self.assertTrue(supervisor.process_selection_matches(observed["state"], replacement))
        finally:
            if replacement:
                original(state, lock, expected_process=replacement)


class ServiceReplacementRaceTests(unittest.TestCase):
    def setUp(self):
        self.f = service_fixture.CanarySystemdServiceTests()
        self.addCleanup(self.f.doCleanups)
        self.f.setUp()

    def test_stop_signal_after_replacement_refuses_instead_of_adopting_child(self):
        class StopAfterReplacement(service_fixture.FakeStopEvent):
            def wait(inner, timeout):
                result = super().wait(timeout)
                if result:
                    fake = self.f.fake
                    fake.state = dict(fake.state, fence=2, pid=9999,
                                      process_group=9999, process_start="other")
                return result

        with self.assertRaisesRegex(ValueError, "fence changed"):
            self.f.run_wrapper(stop_event=StopAfterReplacement([0.0], 1))
        self.assertEqual(self.f.fake.stops, 0)
        self.assertEqual(self.f.fake.state["pid"], 9999)
        self.assertEqual(self.f.fake.state["phase"], "running")

    def test_exception_cleanup_does_not_adopt_replacement(self):
        class ReplacedStatus(service_fixture.FakeSupervisor):
            def status(inner, *_args):
                inner.state = dict(inner.state, fence=2, pid=9999,
                                   process_group=9999, process_start="replacement")
                raise OSError("lost status")
        fake = ReplacedStatus()
        with self.assertRaisesRegex(OSError, "lost status"):
            self.f.run_wrapper(supervisor_api=fake, stop_event=threading.Event())
        self.assertEqual(fake.stops, 0)
        self.assertEqual(fake.state["phase"], "running")

    def test_same_fence_but_changed_process_identity_refuses_readiness(self):
        class ReplacedStatus(service_fixture.FakeSupervisor):
            def status(inner, *_args):
                inner.state = dict(inner.state, process_start="other")
                return super().status(*_args)
        fake = ReplacedStatus()
        with self.assertRaisesRegex(ValueError, "did not remain healthy"):
            self.f.run_wrapper(supervisor_api=fake, stop_event=threading.Event())
        self.assertEqual(fake.stops, 0)
        self.assertFalse(any("READY=1" in m for m in self.f.messages))

    def test_invalid_watchdog_environment_refuses_before_start(self):
        with self.assertRaises(ValueError):
            self.f.run_wrapper(environ={"WATCHDOG_USEC": "not-a-number"},
                               stop_event=threading.Event())
        self.assertFalse(self.f.fake.started)


if __name__ == "__main__":
    unittest.main()
