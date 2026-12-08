"""Durable cohort handoff precedes gate release; crash recovery stays fenced."""
import os
import signal
import time
import unittest
from unittest.mock import patch

import canary_cohort_executor as cohort
import canary_supervisor as supervisor
import test_canary_cohort_executor as fixtures


class HandoffTests(unittest.TestCase):
    def setUp(self):
        self.f = fixtures.ShadowCohortExecutorTests()
        self.f.setUp()
        self.addCleanup(self.f.doCleanups)
        self.addCleanup(self.cleanup_children)

    def start(self):
        return self.f.start()

    def receipt(self):
        return self.f.read_receipt()

    def paths(self, entry):
        return cohort.workload_paths(self.f.state_root / self.f.cohort_id,
                                     self.f.work_root / self.f.cohort_id,
                                     entry["workload_id"])

    def stop(self):
        return cohort.stop_cohort(self.f.state_root, self.f.cohort_id)

    def cleanup_children(self):
        # Cleanup only fixture-owned recorded groups. A deliberately corrupted
        # cohort receipt must not prevent cleanup of disposable test processes.
        base = self.f.state_root / self.f.cohort_id / "workloads"
        for path in base.glob("*/state.json"):
            try:
                state = supervisor.read_state(path)
                if state["phase"] != "stopped" and supervisor.process_matches(state):
                    supervisor.stop(path, path.parent / "supervisor.lock",
                                    expected_process=supervisor.selected_process(state))
            except (ValueError, OSError):
                pass

    def wait_until(self, predicate):
        deadline = time.monotonic() + 3
        while not predicate():
            self.assertLess(time.monotonic(), deadline, "fixture did not settle")
            time.sleep(0.02)

    def run_crashing_controller(self, hook):
        # The real child runs behind the real pipe gate. _exit bypasses
        # Python finally/exception cleanup, as controller loss would.
        pid = os.fork()
        if pid == 0:
            try:
                hook()
                self.start()
                os._exit(99)
            except BaseException:
                os._exit(98)
        deadline = time.monotonic() + 10
        while True:
            found, result = os.waitpid(pid, os.WNOHANG)
            if found:
                break
            if time.monotonic() >= deadline:
                os.kill(pid, signal.SIGKILL)
                os.waitpid(pid, 0)
                self.fail("crashing controller did not exit")
            time.sleep(0.02)
        self.assertEqual(os.waitstatus_to_exitcode(result), 77)

    def assert_stopped(self, result):
        self.assertEqual(result["phase"], "stopped")
        self.assertEqual(result["stop_errors"], [])
        self.assertFalse(any(entry["started"] for entry in result["workloads"]))
        for entry in result["workloads"]:
            if entry["process_group"] is not None:
                self.assertFalse(supervisor.group_has_live_members(entry["process_group"]))

    def test_every_gate_has_persisted_exact_cohort_and_supervisor_identity(self):
        real_write = os.write
        releases = []

        def inspect_gate(fd, data):
            if data == b"G":
                receipt = self.receipt()
                self.assertEqual(receipt["phase"], "starting")
                selected = [e for e in receipt["workloads"]
                            if e["started"] and e["workload_id"] not in releases]
                self.assertEqual(len(selected), 1)
                entry = selected[0]
                state_path, _, workdir = self.paths(entry)
                state = supervisor.read_state(state_path)
                self.assertEqual(state["phase"], "starting")
                self.assertTrue(cohort.state_matches_entry(state, entry))
                self.assertFalse((workdir / "observed.json").exists())
                releases.append(entry["workload_id"])
            return real_write(fd, data)

        with patch.object(supervisor.os, "write", side_effect=inspect_gate):
            running = self.start()
        self.assertEqual(releases, [e["workload_id"] for e in running["workloads"]])
        self.assert_stopped(self.stop())

    def test_controller_crash_after_handoff_before_gate_closes_without_exec(self):
        def hook():
            original = cohort.write_receipt

            def crash(path, receipt, *args, **kwargs):
                original(path, receipt, *args, **kwargs)
                if receipt["phase"] == "starting" and any(e["started"] for e in receipt["workloads"]):
                    os._exit(77)

            cohort.write_receipt = crash

        self.run_crashing_controller(hook)
        receipt = self.receipt()
        self.assertEqual(receipt["phase"], "starting")
        entry = next(e for e in receipt["workloads"] if e["started"])
        state_path, _, workdir = self.paths(entry)
        self.assertTrue(cohort.state_matches_entry(supervisor.read_state(state_path), entry))
        self.wait_until(lambda: not supervisor.group_has_live_members(entry["process_group"]))
        self.assertFalse((workdir / "observed.json").exists())
        with patch.object(supervisor, "terminate_group") as terminate:
            result = self.stop()
            terminate.assert_not_called()
        self.assert_stopped(result)
        self.assertEqual(next(e for e in result["workloads"] if e["pid"] == entry["pid"])["stop_action"],
                         "already_stopped")

    def test_controller_crash_after_exec_before_start_return_retains_real_group(self):
        def hook():
            original = supervisor.write_state

            def crash(path, state):
                original(path, state)
                if state["phase"] == "running":
                    os._exit(77)

            supervisor.write_state = crash

        self.run_crashing_controller(hook)
        receipt = self.receipt()
        self.assertEqual(receipt["phase"], "starting")
        entry = next(e for e in receipt["workloads"] if e["started"])
        state_path, _, workdir = self.paths(entry)
        self.assertTrue(cohort.state_matches_entry(supervisor.read_state(state_path), entry))
        self.wait_until(lambda: (workdir / "observed.json").exists())
        self.assertTrue(supervisor.group_has_live_members(entry["process_group"]))
        self.assert_stopped(self.stop())

    def test_controller_crash_before_handoff_never_executes_or_claims_stopped(self):
        def hook():
            original = supervisor.write_state

            def crash(path, state):
                original(path, state)
                if state["phase"] == "starting":
                    os._exit(77)

            supervisor.write_state = crash

        self.run_crashing_controller(hook)
        receipt = self.receipt()
        self.assertFalse(any(e["started"] for e in receipt["workloads"]))
        entry = receipt["workloads"][0]
        state_path, _, workdir = self.paths(entry)
        selected = supervisor.read_state(state_path)
        self.assertEqual(selected["phase"], "starting")
        self.wait_until(lambda: not supervisor.group_has_live_members(selected["process_group"]))
        self.assertFalse((workdir / "observed.json").exists())
        with patch.object(supervisor, "terminate_group") as terminate:
            partial = self.stop()
            terminate.assert_not_called()
        self.assertEqual(partial["phase"], "partial-stop")
        self.assertTrue(partial["stop_errors"])
        self.assertFalse(any(e["started"] for e in partial["workloads"]))

    def test_failed_receipt_write_prevents_exec_and_stops_selected_group(self):
        original = cohort.write_receipt
        first = True

        def refuse(path, receipt, *args, **kwargs):
            nonlocal first
            if first and any(e["started"] for e in receipt["workloads"]):
                first = False
                raise OSError("injected receipt persistence failure")
            return original(path, receipt, *args, **kwargs)

        with patch.object(cohort, "write_receipt", side_effect=refuse):
            with self.assertRaisesRegex(OSError, "persistence failure"):
                self.start()
        result = self.receipt()
        self.assertEqual(result["phase"], "failed")
        self.assertEqual(result["stop_errors"], [])
        entry = next(e for e in result["workloads"] if e["pid"] is not None)
        state_path, _, workdir = self.paths(entry)
        self.assertEqual(supervisor.read_state(state_path)["phase"], "stopped")
        self.assertFalse(supervisor.group_has_live_members(entry["process_group"]))
        self.assertFalse((workdir / "observed.json").exists())

    def test_policy_change_after_durable_handoff_prevents_gate_release(self):
        original = cohort.write_receipt
        changed = False

        def change(path, receipt, *args, **kwargs):
            nonlocal changed
            original(path, receipt, *args, **kwargs)
            if not changed and any(e["started"] for e in receipt["workloads"]):
                changed = True
                self.f.journal.apply("abort", {
                    "kind": "rollback", "generation": 1, "actor": "operator",
                    "reviewer": "reviewer", "target": self.f.stable,
                }, int(time.time()))

        with patch.object(cohort, "write_receipt", side_effect=change):
            with self.assertRaisesRegex(ValueError, "policy changed"):
                self.start()
        receipt = self.receipt()
        self.assertEqual(receipt["phase"], "failed")
        entry = next(e for e in receipt["workloads"] if e["pid"] is not None)
        self.assertFalse((self.paths(entry)[2] / "observed.json").exists())

    def test_stopped_receipt_cannot_hide_a_replacement_at_same_workload_path(self):
        started = self.start()
        self.assert_stopped(self.stop())
        entry = started["workloads"][0]
        state_path, lock_path, workdir = self.paths(entry)
        replacement = supervisor.start(
            self.f.database, self.f.stable, self.f.artifacts, state_path, lock_path,
            workdir, entry["role"], entry["workload_id"],
        )["state"]
        before = state_path.read_bytes()
        with patch.object(supervisor, "terminate_group") as terminate:
            result = self.stop()
            terminate.assert_not_called()
        self.assertEqual(result["phase"], "partial-stop")
        self.assertFalse(any(e["started"] for e in result["workloads"]))
        self.assertEqual(state_path.read_bytes(), before)
        self.assertTrue(supervisor.process_matches(replacement))

    def test_legacy_unrecorded_child_is_not_automatically_adopted_or_signalled(self):
        started = self.start()
        entry = started["workloads"][0]
        state_path, _, _ = self.paths(entry)
        actual = supervisor.read_state(state_path)
        # Model the old crash gap: supervisor state is running but the
        # cohort never committed the process identity.
        receipt = self.receipt()
        receipt["phase"] = "starting"
        receipt["workloads"][0] = cohort.empty_workload(entry)
        path = cohort.receipt_path(self.f.state_root, self.f.cohort_id)
        cohort.write_receipt(path, receipt, self.f.cohort_id)
        result = self.stop()
        self.assertEqual(result["phase"], "partial-stop")
        self.assertFalse(result["workloads"][0]["started"])
        self.assertTrue(result["stop_errors"])
        self.assertTrue(supervisor.process_matches(actual))
        self.assertEqual(supervisor.read_state(state_path), actual)

    def test_unrecorded_or_inactive_missing_state_does_not_create_new_directory(self):
        self.f.workloads = self.f.workloads[:2]
        self.f.write_manifest()

        def fail(*args, **kwargs):
            raise OSError("launch refused")

        with patch.object(supervisor, "start", side_effect=fail):
            with self.assertRaises(OSError):
                self.start()
        receipt = self.receipt()
        self.assertEqual(receipt["phase"], "failed")
        unused = self.paths(receipt["workloads"][1])[0].parent
        self.assertFalse(unused.exists())
        self.assert_stopped(self.stop())
        self.assertFalse(unused.exists())

    def test_exact_dead_leader_with_occupied_group_is_not_reconciled(self):
        receipt = self.start()
        entry = receipt["workloads"][0]
        state_path, lock_path, _ = self.paths(entry)
        state = supervisor.read_state(state_path)
        before = state_path.read_bytes()
        with patch.object(supervisor, "process_matches", return_value=False), \
                patch.object(supervisor, "group_has_live_members", return_value=True), \
                patch.object(supervisor, "terminate_group") as terminate:
            with self.assertRaisesRegex(ValueError, "absent or has been replaced"):
                supervisor.stop(state_path, lock_path,
                                expected_process=supervisor.selected_process(state))
            terminate.assert_not_called()
        self.assertEqual(state_path.read_bytes(), before)
        self.assertTrue(supervisor.process_matches(state))

    def test_supervisor_cleanup_failure_retains_identity_until_exact_stop(self):
        captured = []

        def refuse_after_release(state):
            captured.append(state.copy())
            raise ValueError("simulated cleanup failure")

        original = supervisor.write_state
        def fail_running(path, state):
            if state["phase"] == "running":
                raise OSError("simulated running-state write failure")
            return original(path, state)

        with patch.object(supervisor, "write_state", side_effect=fail_running), \
                patch.object(supervisor, "terminate_group", side_effect=refuse_after_release):
            with self.assertRaises(OSError):
                self.start()
        result = self.receipt()
        self.assertEqual(result["phase"], "partial-stop")
        entry = next(e for e in result["workloads"] if e["started"])
        state_path, _, _ = self.paths(entry)
        self.assertTrue(cohort.state_matches_entry(supervisor.read_state(state_path), entry))
        self.assertTrue(captured)
        self.assert_stopped(self.stop())

    def test_receipt_refuses_started_entry_with_no_process_identity(self):
        receipt = self.start()
        entry = receipt["workloads"][0]
        broken = dict(entry, pid=None, process_group=None, process_start=None)
        with self.assertRaises(ValueError):
            cohort.validate_workload(broken)
        self.assert_stopped(self.stop())


if __name__ == "__main__":
    unittest.main()
