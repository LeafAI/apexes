"""Offline systemd service contract and fenced-supervisor integration tests."""

import os
import socket
import stat
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

import canary_systemd_service as service
from canary_release import canonical, identity

SELECTION = {"namespace": "production", "registry_sha256": "d" * 64}

GENESIS = {
    "commit": "a" * 40,
    "artifact_sha256": "b" * 64,
    "config_sha256": "c" * 64,
}


class FakeSupervisor:
    def __init__(self):
        self.fence = 0
        self.started = []
        self.stops = 0
        self.recovers = 0
        self.status_results = []
        self.switches = []
        self.approval_selections = []
        self.state = {"phase": "stopped", "fence": 0, "release_id": None}

    def start(
        self,
        database,
        genesis,
        artifact_root,
        state_path,
        lock_path,
        workdir,
        role,
        workload_id,
        expected_policy=None,
        selected_approval=None,
    ):
        self.approval_selections.append(selected_approval)
        self.fence += 1
        self.started.append((database, genesis, artifact_root, role, workload_id))
        selected = expected_policy["stable"] if expected_policy else GENESIS
        self.state = {
            "phase": "running",
            "fence": self.fence,
            "release_id": identity(selected),
            "pid": 1234,
            "process_group": 1234,
            "process_start": "test:1",
        }
        return {
            "state": dict(self.state),
            "shadow_only": True,
            "deployment_authorized": False,
        }

    def switch_shadow(
        self,
        database,
        genesis,
        artifact_root,
        state_path,
        lock_path,
        workdir,
        role,
        workload_id,
        expected_policy=None,
        expected_process=None,
        selected_approval=None,
    ):
        self.approval_selections.append(selected_approval)
        service.supervisor.require_selected_process(self.state, expected_process)
        self.switches.append((role, workload_id, expected_policy))
        self.fence += 1
        self.started.append((database, genesis, artifact_root, role, workload_id))
        selected = expected_policy["stable"]
        self.state = {
            "phase": "running",
            "fence": self.fence,
            "release_id": identity(selected),
            "pid": 1235,
            "process_group": 1235,
            "process_start": "test:2",
        }
        return {
            "state": dict(self.state),
            "shadow_only": True,
            "deployment_authorized": False,
        }

    def status(self, state_path, lock_path):
        if self.status_results:
            result = self.status_results.pop(0)
            return result
        return {
            "state": dict(self.state),
            "process_alive": self.state["phase"] == "running",
        }

    def stop(self, state_path, lock_path, *, expected_process=None):
        service.supervisor.require_selected_process(self.state, expected_process)
        self.stops += 1
        self.state = dict(self.state, phase="stopped")
        return {
            "state": dict(self.state),
            "shadow_only": True,
            "deployment_authorized": False,
        }

    def recover(self, state_path, lock_path):
        self.recovers += 1
        self.state = {"phase": "stopped", "fence": self.fence}
        return {
            "state": dict(self.state),
            "shadow_only": True,
            "deployment_authorized": False,
        }


class FakeStopEvent:
    def __init__(self, clock, stop_after):
        self.clock = clock
        self.stop_after = stop_after
        self.calls = 0

    def wait(self, timeout):
        self.calls += 1
        self.clock[0] += timeout
        return self.calls >= self.stop_after


class CanarySystemdServiceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.config = {
            "schema_version": 1,
            "workload_id": "shadow-engine-a",
            "role": "candidate",
            "database": str(self.root / "policy.db"),
            "genesis_release": str(self.root / "genesis.json"),
            "artifact_root": str(self.root / "releases"),
            "state_root": str(self.root / "state"),
            "lock_root": str(self.root / "locks"),
            "work_root": str(self.root / "work"),
            "poll_interval_ms": 100,
        }
        for name in ("state_root", "lock_root", "work_root"):
            Path(self.config[name]).mkdir(mode=0o700)
        self.genesis = self.root / "genesis.json"
        self.genesis.write_bytes(canonical(GENESIS).encode("utf-8"))
        self.genesis.chmod(0o600)
        self.fake = FakeSupervisor()
        self.messages = []

    def notify(self, message):
        self.messages.append(message)
        return True

    def run_wrapper(
        self,
        *,
        stop_event=None,
        environ=None,
        monotonic=None,
        notify=None,
        supervisor_api=None,
        policy_reader=None,
    ):
        kwargs = {
            "stop_event": stop_event,
            "environ": environ or {},
            "notify": notify or self.notify,
            "supervisor_api": supervisor_api or self.fake,
        }
        if monotonic is not None:
            kwargs["monotonic"] = monotonic
        if policy_reader is not None:
            kwargs["policy_reader"] = policy_reader
        with patch.object(service, "read_document", return_value=GENESIS):
            return service.run_service(
                self.config, self.config["workload_id"], **kwargs
            )

    def test_config_requires_exact_fields_normalized_absolute_paths_and_distinct_roots(
        self,
    ):
        valid = service.validate_config(self.config)
        self.assertEqual(valid["workload_id"], "shadow-engine-a")
        for mutate in (
            lambda value: value.update(extra=True),
            lambda value: value.update(role="live"),
            lambda value: value.update(workload_id="../orders"),
            lambda value: value.update(poll_interval_ms=99),
            lambda value: value.update(database="relative.db"),
            lambda value: value.update(lock_root=value["state_root"]),
            lambda value: value.update(work_root=value["state_root"] + "/child"),
        ):
            changed = dict(self.config)
            mutate(changed)
            with self.subTest(changed=changed), self.assertRaises(ValueError):
                service.validate_config(changed)

    def test_policy_follow_config_requires_v3_explicit_boolean_stable_role_and_selection(self):
        follow = dict(self.config, schema_version=3, follow_policy=True, role="stable", approval_selection=SELECTION)
        normalized = service.validate_config(follow)
        self.assertTrue(normalized["follow_policy"])
        self.assertEqual(normalized["role"], "stable")
        for mutate in (
            lambda value: value.pop("follow_policy"),
            lambda value: value.pop("approval_selection"),
            lambda value: value.update(approval_selection={"namespace": "production"}),
            lambda value: value.update(approval_selection=dict(SELECTION, registry_sha256="D" * 64)),
            lambda value: value.update(follow_policy=False),
            lambda value: value.update(follow_policy=1),
            lambda value: value.update(role="candidate"),
            lambda value: value.update(extra=True),
        ):
            changed = dict(follow)
            mutate(changed)
            with self.subTest(changed=changed), self.assertRaises(ValueError):
                service.validate_config(changed)

    def test_config_reader_requires_private_regular_single_link_canonical_bytes(self):
        path = self.root / "workload.json"
        path.write_bytes(canonical(self.config).encode("utf-8"))
        path.chmod(0o600)
        self.assertEqual(service.read_config(path)["workload_id"], "shadow-engine-a")
        duplicate = self.root / "workload-alias.json"
        os.link(path, duplicate)
        with self.assertRaisesRegex(ValueError, "singly-linked"):
            service.read_config(path)
        duplicate.unlink()
        path.chmod(0o644)
        with self.assertRaisesRegex(ValueError, "private"):
            service.read_config(path)
        path.chmod(0o600)
        path.write_text('{"schema_version":1,"schema_version":1}')
        with self.assertRaises(ValueError):
            service.read_config(path)

    def test_config_reader_refuses_symlink_leaf_and_parent(self):
        target = self.root / "target.json"
        target.write_bytes(canonical(self.config).encode("utf-8"))
        target.chmod(0o600)
        link = self.root / "link.json"
        link.symlink_to(target)
        with self.assertRaises(OSError):
            service.read_config(link)
        parent_link = self.root / "parent-link"
        parent_link.symlink_to(self.root, target_is_directory=True)
        with self.assertRaises(OSError):
            service.read_config(parent_link / "target.json")

    def test_workload_paths_are_private_and_status_does_not_create_workdir(self):
        state_path, lock_path, workdir = service.workload_paths(
            self.config, create=False, create_workdir=False
        )
        self.assertEqual(state_path.name, "shadow-engine-a.json")
        self.assertEqual(lock_path.name, "shadow-engine-a.lock")
        self.assertFalse(workdir.exists())
        service.workload_paths(self.config, create=True)
        info = workdir.lstat()
        self.assertTrue(stat.S_ISDIR(info.st_mode))
        self.assertEqual(stat.S_IMODE(info.st_mode), 0o700)
        self.assertEqual(info.st_uid, os.getuid())

    def test_system_tmp_parent_is_accepted_only_with_root_owned_sticky_bit(self):
        shared = Path("/tmp")
        info = shared.lstat()
        if info.st_uid == 0 and info.st_mode & stat.S_ISVTX:
            target = shared / f"apexes-canary-test-{os.getpid()}"
            service._ensure_private_directory(target, create=True)
            target.rmdir()
        else:
            self.skipTest(
                "host temp directory is not a root-owned sticky shared directory"
            )

    def test_workload_directory_creation_refuses_symlinked_parent_components(self):
        real_root = self.root / "real-root"
        real_root.mkdir(mode=0o700)
        link_root = self.root / "linked-root"
        link_root.symlink_to(real_root, target_is_directory=True)
        config = dict(self.config)
        config["state_root"] = str(link_root / "state")
        with self.assertRaises(OSError):
            service.workload_paths(config, create=True)
        self.assertFalse((real_root / "state").exists())

    def test_notify_systemd_sends_bounded_local_datagram(self):
        address = self.root / "notify.sock"
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as receiver:
            receiver.bind(str(address))
            receiver.settimeout(1)
            self.assertTrue(
                service.notify_systemd("READY=1", {"NOTIFY_SOCKET": str(address)})
            )
            self.assertEqual(receiver.recv(100), b"READY=1")
        for bad in (
            {},
            {"NOTIFY_SOCKET": "udp://host"},
            {"NOTIFY_SOCKET": "/" + "x" * 120},
        ):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                service.notify_systemd("READY=1", bad)

    def test_watchdog_interval_is_half_of_bounded_interval_and_pid_scoped(self):
        self.assertIsNone(service.watchdog_interval({}))
        self.assertEqual(service.watchdog_interval({"WATCHDOG_USEC": "2000000"}), 1.0)
        with self.assertRaisesRegex(ValueError, "different process"):
            service.watchdog_interval(
                {
                    "WATCHDOG_USEC": "2000000",
                    "WATCHDOG_PID": str(os.getpid() + 1),
                }
            )
        for raw in ("0", "nope", "999999999999999"):
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                service.watchdog_interval({"WATCHDOG_USEC": raw})

    def test_service_ready_watchdog_and_clean_stop_use_one_fencing_generation(self):
        clock = [0.0]
        event = FakeStopEvent(clock, stop_after=8)
        result = self.run_wrapper(
            stop_event=event,
            environ={"WATCHDOG_USEC": "400000"},
            monotonic=lambda: clock[0],
        )
        self.assertEqual(result, 0)
        self.assertEqual(self.fake.started[0][-2:], ("candidate", "shadow-engine-a"))
        self.assertEqual(self.fake.stops, 1)
        self.assertTrue(self.messages[0].startswith("READY=1"))
        self.assertIn("STOPPING=1", self.messages)
        self.assertGreaterEqual(self.messages.count("WATCHDOG=1"), 1)
        self.assertTrue(all("live" not in message.lower() for message in self.messages))

    @staticmethod
    def policy_snapshot(stable, generation):
        return {"generation": generation, "stable": stable}

    @staticmethod
    def approved_change(before, after, kind, operation, reviewed_at):
        state_digest = (
            __import__("hashlib")
            .sha256((canonical(before) + "\n").encode("ascii"))
            .hexdigest()
        )
        command = {
            "kind": kind,
            "generation": before["generation"],
            "actor": "alice",
            "reviewer": "bob",
            "approval_verification": {
                "version": 1,
                "operation": operation,
                **SELECTION,
                "signatures": {"actor": {"identity": "alice"}, "reviewer": {"identity": "bob"}},
                "generation": before["generation"],
                "state_sha256": state_digest,
                "approval_verified": True,
                "deployment_authorized": False,
                "journal_mutated": False,
            },
        }
        return {
            "generation": after["generation"],
            "operation": operation,
            "command": command,
            "stable": after["stable"],
        }

    def test_policy_follow_stages_do_not_switch_shadow_release(self):
        follow = dict(self.config, schema_version=3, follow_policy=True, role="stable", approval_selection=SELECTION)
        initial = self.policy_snapshot(GENESIS, 0)
        staged = self.policy_snapshot(GENESIS, 1)
        snapshots = iter(((initial, None), (staged, None)))
        result = service.run_service(
            follow,
            follow["workload_id"],
            notify=self.notify,
            stop_event=FakeStopEvent([0.0], 2),
            supervisor_api=self.fake,
            policy_reader=lambda *_, **__: next(snapshots),
        )
        self.assertEqual(result, 0)
        self.assertEqual(self.fake.switches, [])
        self.assertEqual(self.fake.started[0][-2:], ("stable", "shadow-engine-a"))

    def test_policy_follow_requires_two_party_receipt_before_switching_stable(self):
        follow = dict(self.config, schema_version=3, follow_policy=True, role="stable", approval_selection=SELECTION)
        new_release = {
            "commit": "f" * 40,
            "artifact_sha256": "a" * 64,
            "config_sha256": "b" * 64,
        }
        initial = self.policy_snapshot(GENESIS, 0)
        promoted = self.policy_snapshot(new_release, 1)
        change = self.approved_change(initial, promoted, "promote", "promote-op", 101)
        snapshots = iter(((initial, None), (promoted, change)))
        result = service.run_service(
            follow,
            follow["workload_id"],
            notify=self.notify,
            stop_event=FakeStopEvent([0.0], 2),
            supervisor_api=self.fake,
            policy_reader=lambda *_, **__: next(snapshots),
        )
        self.assertEqual(result, 0)
        self.assertEqual(len(self.fake.switches), 1)
        self.assertEqual(self.fake.approval_selections, [SELECTION, SELECTION])
        self.assertEqual(self.fake.switches[0][0:2], ("stable", "shadow-engine-a"))
        self.assertEqual(self.fake.state["release_id"], identity(new_release))
        self.assertGreater(self.fake.state["fence"], 1)
        self.assertTrue(
            any("follows approved stable release" in m for m in self.messages)
        )

    def test_policy_follow_rejects_unsigned_stable_change_and_stops_without_switch(
        self,
    ):
        follow = dict(self.config, schema_version=3, follow_policy=True, role="stable", approval_selection=SELECTION)
        new_release = {
            "commit": "f" * 40,
            "artifact_sha256": "a" * 64,
            "config_sha256": "b" * 64,
        }
        initial = self.policy_snapshot(GENESIS, 0)
        promoted = self.policy_snapshot(new_release, 1)
        unsigned_change = {
            "generation": 1,
            "operation": "unsigned-promote",
            "command": {"kind": "promote", "generation": 0},
            "stable": new_release,
        }
        snapshots = iter(((initial, None), (promoted, unsigned_change)))
        with self.assertRaisesRegex(ValueError, "independently verified approval"):
            service.run_service(
                follow,
                follow["workload_id"],
                notify=self.notify,
                stop_event=FakeStopEvent([0.0], 2),
                supervisor_api=self.fake,
                policy_reader=lambda *_, **__: next(snapshots),
            )
        self.assertEqual(self.fake.switches, [])
        self.assertEqual(self.fake.stops, 1)

    def test_policy_follow_rejects_unapproved_stable_at_startup(self):
        follow = dict(self.config, schema_version=3, follow_policy=True, role="stable", approval_selection=SELECTION)
        new_release = {
            "commit": "f" * 40,
            "artifact_sha256": "a" * 64,
            "config_sha256": "b" * 64,
        }
        changed = self.policy_snapshot(new_release, 1)
        unsigned_change = {
            "generation": 1,
            "operation": "unsigned-promote",
            "command": {"kind": "promote", "generation": 0},
            "stable": new_release,
        }
        with self.assertRaisesRegex(ValueError, "independently verified approval"):
            service.run_service(
                follow,
                follow["workload_id"],
                notify=self.notify,
                stop_event=threading.Event(),
                supervisor_api=self.fake,
                policy_reader=lambda *_, **__: (changed, unsigned_change),
            )
        self.assertEqual(self.fake.started, [])

    def test_policy_follow_accepts_signed_rollback_to_previous_stable(self):
        follow = dict(self.config, schema_version=3, follow_policy=True, role="stable", approval_selection=SELECTION)
        promoted_release = {
            "commit": "f" * 40,
            "artifact_sha256": "a" * 64,
            "config_sha256": "b" * 64,
        }
        initial = self.policy_snapshot(promoted_release, 1)
        rolled_back = self.policy_snapshot(GENESIS, 2)
        prior_change = self.approved_change(
            self.policy_snapshot(GENESIS, 0), initial, "promote", "promote-op", 100
        )
        rollback_change = self.approved_change(
            initial, rolled_back, "rollback", "rollback-op", 102
        )
        snapshots = iter(((initial, prior_change), (rolled_back, rollback_change)))
        result = service.run_service(
            follow,
            follow["workload_id"],
            notify=self.notify,
            stop_event=FakeStopEvent([0.0], 2),
            supervisor_api=self.fake,
            policy_reader=lambda *_, **__: next(snapshots),
        )
        self.assertEqual(result, 0)
        self.assertEqual(len(self.fake.switches), 1)
        self.assertEqual(self.fake.state["release_id"], identity(GENESIS))


    def test_legacy_v2_follow_refuses_before_creating_or_starting_workload(self):
        config = dict(self.config, schema_version=2, follow_policy=True, role="stable")
        with self.assertRaisesRegex(ValueError, "requires schema v3"):
            service.run_service(config, config["workload_id"], notify=self.notify,
                                supervisor_api=self.fake)
        self.assertEqual(self.fake.started, [])
        self.assertEqual(list(Path(config["state_root"]).iterdir()), [])
        self.assertEqual(list(Path(config["work_root"]).iterdir()), [])

    def test_cold_start_at_genesis_requires_selected_approval_for_retained_rollback(self):
        config = dict(self.config, schema_version=3, follow_policy=True,
                      role="stable", approval_selection=SELECTION)
        previous = dict(GENESIS, commit="f" * 40)
        before = self.policy_snapshot(previous, 1)
        after = self.policy_snapshot(GENESIS, 2)
        change = self.approved_change(before, after, "rollback", "rollback-op", 102)
        change["command"]["approval_verification"]["registry_sha256"] = "e" * 64
        with self.assertRaisesRegex(ValueError, "trust root"):
            service.run_service(config, config["workload_id"], notify=self.notify,
                                supervisor_api=self.fake,
                                policy_reader=lambda *_, **__: (after, change))
        self.assertEqual(self.fake.started, [])

    def test_wrong_registry_on_new_stable_stops_old_child_without_switch(self):
        config = dict(self.config, schema_version=3, follow_policy=True,
                      role="stable", approval_selection=SELECTION)
        initial = self.policy_snapshot(GENESIS, 0)
        promoted = self.policy_snapshot(dict(GENESIS, commit="f" * 40), 1)
        change = self.approved_change(initial, promoted, "promote", "promote-op", 101)
        change["command"]["approval_verification"]["namespace"] = "other"
        snapshots = iter(((initial, None), (promoted, change)))
        def selected_reader(*_, **kwargs):
            self.assertEqual(kwargs["selected_approval"], SELECTION)
            return next(snapshots)
        with self.assertRaisesRegex(ValueError, "trust root"):
            service.run_service(config, config["workload_id"], notify=self.notify,
                                stop_event=FakeStopEvent([0.0], 2),
                                supervisor_api=self.fake, policy_reader=selected_reader)
        self.assertEqual(self.fake.switches, [])
        self.assertEqual(self.fake.stops, 1)

    def test_actual_config_file_can_reach_status_entrypoint(self):
        config_path = self.root / "status-config.json"
        config_path.write_bytes(canonical(self.config).encode())
        config_path.chmod(0o600)
        # read_config validates the disk document but must not hand a
        # partially normalized object to an entrypoint that validates again.
        loaded = service.read_config(config_path)
        self.assertEqual(loaded, self.config)
        service.workload_paths(service.validate_config(loaded))
        result = service.status(loaded, loaded["workload_id"], supervisor_api=self.fake)
        self.assertEqual(result["state"]["phase"], "stopped")

    def test_failed_child_returns_failure_for_systemd_restart_and_exec_stop_post_recovery(
        self,
    ):
        self.fake.status_results.extend(
            (
                {
                    "state": {"phase": "running", "fence": 1, "release_id": identity(GENESIS),
                              "pid": 1234, "process_group": 1234, "process_start": "test:1"},
                    "process_alive": True,
                },
                {
                    "state": {"phase": "failed", "fence": 1, "release_id": "d" * 64},
                    "process_alive": False,
                },
            )
        )
        result = self.run_wrapper(stop_event=FakeStopEvent([0.0], 2))
        self.assertEqual(result, 1)
        self.assertEqual(self.fake.stops, 0)
        self.assertTrue(
            any("exited or lost its fence" in message for message in self.messages)
        )
        recovered = service.recover_stale(
            self.config,
            "shadow-engine-a",
            supervisor_api=self.fake,
        )
        self.assertEqual(recovered["state"]["phase"], "stopped")
        self.assertEqual(self.fake.recovers, 1)

    def test_ready_notification_failure_stops_only_the_same_live_fenced_child(self):
        def refused(_message):
            return False

        with self.assertRaisesRegex(ValueError, "did not accept READY"):
            self.run_wrapper(stop_event=threading.Event(), notify=refused)
        self.assertEqual(self.fake.stops, 1)

    def test_supervisor_status_exception_attempts_fenced_cleanup(self):
        class FailingStatus(FakeSupervisor):
            def status(self, *_args):
                raise OSError("status socket failed")

        fake = FailingStatus()
        with self.assertRaisesRegex(OSError, "status socket"):
            self.run_wrapper(stop_event=threading.Event(), supervisor_api=fake)
        self.assertEqual(fake.stops, 1)

    def test_wrong_instance_is_refused_before_supervisor_start(self):
        with (
            patch.object(service, "read_document", return_value=GENESIS),
            self.assertRaisesRegex(ValueError, "does not match"),
        ):
            service.run_service(
                self.config, "another-workload", supervisor_api=self.fake
            )
        self.assertEqual(self.fake.started, [])

    def test_stale_recovery_and_status_are_fenced_to_the_configured_instance(self):
        workdir = Path(self.config["work_root"]) / self.config["workload_id"]
        result = service.status(
            self.config, "shadow-engine-a", supervisor_api=self.fake
        )
        self.assertEqual(result["state"]["phase"], "stopped")
        self.assertFalse(workdir.exists())
        with self.assertRaisesRegex(ValueError, "does not match"):
            service.recover_stale(self.config, "other", supervisor_api=self.fake)

    def test_systemd_unit_has_bounded_restart_watchdog_and_hardening(self):
        unit = (
            Path(__file__).parents[1] / "deploy/systemd/apexes-canary-shadow@.service"
        ).read_text()
        for expected in (
            "Type=notify",
            "WatchdogSec=20s",
            "Restart=on-failure",
            "RestartSec=5s",
            "StartLimitBurst=3",
            "KillMode=mixed",
            "ExecStopPost=",
            "NoNewPrivileges=yes",
            "ProtectSystem=strict",
            "ProtectHome=yes",
            "PrivateTmp=yes",
            "PrivateDevices=yes",
            "CapabilityBoundingSet=",
            "AmbientCapabilities=",
            "APEXES_LIVE_TRADING_DISABLED",
        ):
            if expected == "APEXES_LIVE_TRADING_DISABLED":
                wrapper = (
                    Path(__file__).parents[1] / "scripts/canary_supervisor.py"
                ).read_text()
                self.assertIn(expected, wrapper)
            else:
                self.assertIn(expected, unit)
        section = None
        seen = set()
        for line in unit.splitlines():
            if not line or line.startswith("#"):
                continue
            if line.startswith("[") and line.endswith("]"):
                section = line
                self.assertIn(section, ("[Unit]", "[Service]", "[Install]"))
                continue
            self.assertIsNotNone(section)
            self.assertIn("=", line)
            key, value = line.split("=", 1)
            self.assertTrue(key)
            if key in ("CapabilityBoundingSet", "AmbientCapabilities"):
                self.assertEqual(value, "")
            else:
                self.assertTrue(value)
            self.assertNotIn((section, key), seen)
            seen.add((section, key))
        self.assertNotIn("--live", unit)
        self.assertNotIn("--orders-enabled", unit)


if __name__ == "__main__":
    unittest.main()
