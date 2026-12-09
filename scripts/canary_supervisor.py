#!/usr/bin/env python3
"""Fenced local process supervisor for explicitly shadow-only canary workloads.

This is an operator-controlled shadow harness, not a live deployment manager.
It never accepts a live mode, order route, network endpoint, or arbitrary argv.
The selected release must be byte-verified and its child is always started with
shadow-only/order-disabled flags and an isolated working directory.
"""
import argparse
from contextlib import nullcontext
import fcntl
import json
import os
from pathlib import Path
import signal
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time

import canary_audit as audit

from canary_artifacts import verify_release_root
from canary_release import HEX, IDENT, Journal, canonical, identity, read_document, release, require
from production_release_gate import identity as file_identity, unique_pairs

MAX_STATE = 64 * 1024
MAX_CONFIG = 4 * 1024 * 1024
STOP_TIMEOUT = 5.0


class SupervisorLock:
    def __init__(self, path):
        self.path = Path(path)
        self.fd = None

    def __enter__(self):
        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        flags = os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW
        self.fd = os.open(self.path, flags, 0o600)
        parent_info = os.stat(self.path.parent, follow_symlinks=False)
        require(stat.S_ISDIR(parent_info.st_mode) and parent_info.st_uid == os.getuid()
                and parent_info.st_mode & 0o077 == 0,
                "supervisor directory must be private and owner-controlled")
        info = os.fstat(self.fd)
        require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1
                and info.st_uid == os.getuid() and info.st_mode & 0o077 == 0,
                "supervisor lock must be a private regular file")
        try:
            fcntl.flock(self.fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(self.fd)
            self.fd = None
            raise ValueError("another supervisor operation is active") from None
        return self

    def __exit__(self, *_):
        if self.fd is not None:
            fcntl.flock(self.fd, fcntl.LOCK_UN)
            os.close(self.fd)
            self.fd = None


def initial_state():
    return {"schema_version": 1, "fence": 0, "phase": "stopped",
            "release_id": None, "pid": None, "process_start": None,
            "process_group": None, "started_at": None, "updated_at": 0}


def validate_state(value):
    fields = {"schema_version", "fence", "phase", "release_id", "pid",
              "process_start", "process_group", "started_at", "updated_at"}
    require(type(value) is dict and set(value) == fields, "invalid supervisor state fields")
    require(value["schema_version"] == 1 and type(value["schema_version"]) is int,
            "unsupported supervisor state")
    require(type(value["fence"]) is int and 0 <= value["fence"] <= 2**63 - 1,
            "invalid fencing generation")
    require(value["phase"] in ("stopped", "starting", "running", "stopping", "failed"),
            "invalid supervisor phase")
    require(type(value["updated_at"]) is int and value["updated_at"] >= 0,
            "invalid supervisor timestamp")
    if value["phase"] == "stopped":
        require(all(value[key] is None for key in
                    ("release_id", "pid", "process_start", "process_group", "started_at")),
                "stopped state retains process identity")
    else:
        require(isinstance(value["release_id"], str) and HEX.fullmatch(value["release_id"]),
                "invalid supervised release")
        require(type(value["pid"]) is int and value["pid"] > 1
                and value["process_group"] == value["pid"], "invalid process identity")
        require(isinstance(value["process_start"], str) and value["process_start"],
                "missing process start identity")
        require(type(value["started_at"]) is int and value["started_at"] > 0,
                "invalid process start time")
    return value


def read_state(path):
    path = Path(path).absolute()
    parent_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        parent_info = os.fstat(parent_fd)
        require(stat.S_ISDIR(parent_info.st_mode) and parent_info.st_uid == os.getuid()
                and parent_info.st_mode & 0o077 == 0,
                "supervisor state directory must be private and owner-controlled")
        parent_before = directory_identity(parent_info)
        try:
            fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                         dir_fd=parent_fd)
        except FileNotFoundError:
            return initial_state()
        try:
            before = os.fstat(fd)
            require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1
                    and before.st_uid == os.getuid() and before.st_mode & 0o077 == 0,
                    "supervisor state must be a private singly-linked regular file")
            require(before.st_size <= MAX_STATE, "oversized supervisor state")
            chunks = bytearray()
            while len(chunks) <= MAX_STATE:
                block = os.read(fd, min(4096, MAX_STATE + 1 - len(chunks)))
                if not block:
                    break
                chunks.extend(block)
            after = os.fstat(fd)
            named = os.stat(path.name, dir_fd=parent_fd, follow_symlinks=False)
            require(file_identity(before) == file_identity(after) == file_identity(named),
                    "supervisor state identity changed")
            require(parent_before == directory_identity(os.fstat(parent_fd))
                    == directory_identity(path.parent.lstat()),
                    "supervisor state directory changed")
            require(len(chunks) <= MAX_STATE and chunks, "invalid supervisor state bytes")
            data = bytes(chunks)
        finally:
            os.close(fd)
    finally:
        os.close(parent_fd)
    value = json.loads(data.decode("utf-8"), object_pairs_hook=unique_pairs,
                       parse_float=lambda _: (_ for _ in ()).throw(ValueError("noninteger state")),
                       parse_constant=lambda _: (_ for _ in ()).throw(ValueError("invalid state number")))
    require(canonical(value).encode() == data, "noncanonical supervisor state")
    return validate_state(value)


def directory_identity(info):
    return (info.st_dev, info.st_ino, info.st_uid, stat.S_IMODE(info.st_mode))


def write_state(path, value):
    value = validate_state(value)
    path = Path(path).absolute()
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    parent_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    temporary = None
    try:
        parent_info = os.fstat(parent_fd)
        require(stat.S_ISDIR(parent_info.st_mode) and parent_info.st_uid == os.getuid()
                and parent_info.st_mode & 0o077 == 0,
                "supervisor state directory must be private and owner-controlled")
        before = directory_identity(parent_info)
        fd, temporary = tempfile.mkstemp(prefix=".canary-state-", dir=path.parent)
        try:
            os.fchmod(fd, 0o600)
            payload = canonical(value).encode()
            require(len(payload) <= MAX_STATE, "oversized supervisor state")
            with os.fdopen(fd, "wb", closefd=True) as stream:
                stream.write(payload)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, path.name, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
            temporary = None
            os.fsync(parent_fd)
            require(before == directory_identity(os.fstat(parent_fd))
                    == directory_identity(path.parent.lstat()), "supervisor state directory changed")
        finally:
            if temporary is not None:
                try:
                    os.unlink(temporary)
                except FileNotFoundError:
                    pass
    finally:
        os.close(parent_fd)


def process_start_identity(pid):
    """Return a kernel-observed process start token; None means no such process."""
    if type(pid) is not int or pid <= 1:
        return None
    proc = Path(f"/proc/{pid}/stat")
    try:
        raw = proc.read_text()
        # comm is parenthesized and may itself contain spaces or parentheses.
        fields = raw[raw.rfind(")") + 2:].split()
        return f"linux:{fields[19]}"  # field 22, starttime; fields begin at field 3
    except (FileNotFoundError, ProcessLookupError, PermissionError, IndexError, OSError):
        pass
    try:
        result = subprocess.run(["ps", "-o", "lstart=", "-p", str(pid)],
                                check=False, capture_output=True, text=True, timeout=2)
        token = result.stdout.strip()
        return f"ps:{token}" if result.returncode == 0 and token else None
    except (OSError, subprocess.SubprocessError):
        return None


def process_matches(state):
    if state["phase"] not in ("starting", "running", "stopping"):
        return False
    token = process_start_identity(state["pid"])
    if token is None or token != state["process_start"] or process_is_zombie(state["pid"]):
        return False
    try:
        os.kill(state["pid"], 0)
        return os.getpgid(state["pid"]) == state["process_group"]
    except (ProcessLookupError, PermissionError, OSError):
        return False


def process_is_zombie(pid):
    proc = Path(f"/proc/{pid}/stat")
    try:
        raw = proc.read_text()
        return raw[raw.rfind(")") + 2:][:1] == "Z"
    except (FileNotFoundError, ProcessLookupError, PermissionError, OSError):
        pass
    try:
        result = subprocess.run(["ps", "-o", "stat=", "-p", str(pid)],
                                check=False, capture_output=True, text=True, timeout=2)
        return result.returncode == 0 and result.stdout.strip().startswith("Z")
    except (OSError, subprocess.SubprocessError):
        return False


def wait_process_exit(pid, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process_is_zombie(pid):
            return True
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return True
        except PermissionError:
            return False
        time.sleep(0.05)
    if process_is_zombie(pid):
        return True
    try:
        os.kill(pid, 0)
        return False
    except ProcessLookupError:
        return True


def group_has_live_members(pgid):
    try:
        result = subprocess.run(["ps", "-axo", "pgid=,stat="], check=True,
                                capture_output=True, text=True, timeout=3)
        for line in result.stdout.splitlines():
            fields = line.split()
            if len(fields) >= 2 and fields[0].isdigit() and int(fields[0]) == pgid:
                if not fields[1].startswith("Z"):
                    return True
        return False
    except (OSError, subprocess.SubprocessError, ValueError):
        try:
            os.killpg(pgid, 0)
            return True
        except ProcessLookupError:
            return False
        except PermissionError:
            return True


def wait_group_exit(pgid, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not group_has_live_members(pgid):
            return True
        time.sleep(0.05)
    return not group_has_live_members(pgid)


def terminate_group(state, timeout=STOP_TIMEOUT):
    require(process_matches(state), "refusing to signal a process with a mismatched identity")
    pgid = state["process_group"]
    os.killpg(pgid, signal.SIGTERM)
    if wait_group_exit(pgid, timeout):
        return "terminated"
    # The process group remains reserved while any member is alive. Recheck
    # membership before escalation; never signal a recycled, empty group ID.
    require(group_has_live_members(pgid), "shadow process group exited during shutdown")
    os.killpg(pgid, signal.SIGKILL)
    require(wait_group_exit(pgid, timeout), "shadow process group did not exit")
    return "killed"


def artifact_paths(root, selected):
    selected = release(selected)
    root = Path(root).absolute()
    root_info = root.lstat()
    require(stat.S_ISDIR(root_info.st_mode) and root_info.st_uid == os.getuid()
            and root_info.st_mode & 0o022 == 0,
            "artifact root must be owner-controlled and not group/world writable")
    verify_release_root(root, selected)
    release_dir = root / identity(selected)
    release_info = release_dir.lstat()
    require(stat.S_ISDIR(release_info.st_mode) and release_info.st_uid == os.getuid()
            and release_info.st_mode & 0o022 == 0,
            "release directory must be owner-controlled and not group/world writable")
    artifact = release_dir / "artifact"
    config = release_dir / "config"
    for path, executable in ((artifact, True), (config, False)):
        info = path.lstat()
        require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1
                and info.st_uid == os.getuid(), "release files must be singly-linked owner files")
        require(info.st_size <= (1024 * 1024 * 1024 if executable else MAX_CONFIG),
                "release file exceeds size limit")
        if executable:
            require(info.st_mode & 0o111, "candidate artifact is not executable")
    return artifact, config


def select_release(state, role):
    require(role in ("stable", "candidate"), "only stable or candidate shadow roles are supported")
    selected = state[role]
    require(selected is not None, f"no {role} release is selected")
    return release(selected)


def await_child_identity(pid, timeout=STOP_TIMEOUT):
    """Wait for the forked child to establish its session before opening the gate."""
    deadline = time.monotonic() + timeout
    while True:
        token = process_start_identity(pid)
        try:
            if token is not None and os.getpgid(pid) == pid and not process_is_zombie(pid):
                return token
        except ProcessLookupError:
            break
        if time.monotonic() >= deadline or process_is_zombie(pid):
            break
        time.sleep(0.01)
    raise ValueError("cannot establish child process identity")


def launch_shadow(artifact, config, workdir, fence, release_id, workload_id=None):
    """Fork a gated child so its durable PID/fence record precedes exec."""
    workdir = Path(workdir).absolute()
    info = workdir.lstat()
    require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.getuid()
            and info.st_mode & 0o077 == 0, "shadow workdir must be a private owner directory")
    read_fd, write_fd = os.pipe()
    argv = [str(artifact), "--config", str(config), "--shadow-only", "--orders-disabled"]
    env = {"PATH": "/usr/bin:/bin", "HOME": str(workdir), "LANG": "C",
           "APEXES_CANARY_SHADOW_ONLY": "1", "APEXES_ORDERS_DISABLED": "1",
           "APEXES_LIVE_TRADING_DISABLED": "1", "APEXES_CANARY_FENCE": str(fence),
           "APEXES_CANARY_RELEASE_ID": release_id, "APEXES_CANARY_CONFIG": str(config)}
    if workload_id is not None:
        require(isinstance(workload_id, str) and IDENT.fullmatch(workload_id),
                "invalid shadow workload identity")
        env["APEXES_CANARY_WORKLOAD_ID"] = workload_id
    pid = os.fork()
    if pid == 0:
        try:
            os.close(write_fd)
            os.setsid()
            null_fd = os.open(os.devnull, os.O_RDWR)
            for target in (0, 1, 2):
                os.dup2(null_fd, target)
            if null_fd > 2:
                os.close(null_fd)
            os.chdir(workdir)
            # The lock and unrelated descriptors must not be inherited by the
            # long-running workload. Keep only the one-byte startup gate.
            os.dup2(read_fd, 3)
            if read_fd != 3:
                os.close(read_fd)
            os.closerange(4, os.sysconf("SC_OPEN_MAX"))
            token = os.read(3, 1)
            os.close(3)
            if token != b"G":
                os._exit(125)
            os.execve(str(artifact), argv, env)
        except BaseException:
            os._exit(126)
    os.close(read_fd)
    try:
        token = await_child_identity(pid)
        return pid, token, write_fd
    except BaseException:
        os.close(write_fd)
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        wait_process_exit(pid, STOP_TIMEOUT)
        raise


def inspect_policy(database, genesis, selected_approval=None):
    if selected_approval is None:
        return Journal.inspect_existing(database, genesis)
    return Journal.inspect_existing(database, genesis, selected_approval=selected_approval)


def start_locked(database, genesis, artifact_root, state_path, workdir, role, state,
                 workload_id=None, expected_policy=None, *, before_release=None, selected_approval=None):
    require(state["phase"] == "stopped", "a supervised shadow process is already recorded")
    if before_release is not None:
        require(state == initial_state(), "cohort startup requires unused supervisor state")
    policy = inspect_policy(database, genesis, selected_approval)
    if expected_policy is not None:
        require(policy == expected_policy,
                "canary policy changed before fenced shadow switch")
    selected = select_release(policy, role)
    verified = artifact_paths(artifact_root, selected)
    fence = state["fence"] + 1
    require(fence <= 2**63 - 1, "fencing generation exhausted")
    pid, token, gate_fd = launch_shadow(*verified, workdir, fence, identity(selected), workload_id)
    now = int(time.time())
    running = {"schema_version": 1, "fence": fence, "phase": "starting",
               "release_id": identity(selected), "pid": pid,
               "process_start": token, "process_group": pid,
               "started_at": now, "updated_at": now}
    try:
        write_state(state_path, running)
        # The cohort must durably retain this exact selected process before
        # the child can exec. Never pass the mutable supervisor state itself.
        if before_release is not None:
            before_release(dict(running))
        require(inspect_policy(database, genesis, selected_approval) == policy,
                "canary policy changed before shadow process start")
        require(os.write(gate_fd, b"G") == 1, "shadow gate release failed")
        os.close(gate_fd)
        gate_fd = None
        time.sleep(0.05)
        require(process_matches(running), "shadow process exited during startup")
        running["phase"] = "running"
        running["updated_at"] = int(time.time())
        write_state(state_path, running)
    except BaseException:
        if gate_fd is not None:
            os.close(gate_fd)
        # Preserve the durable identity unless the selected group is
        # verified absent. A failed startup may already have descendants.
        try:
            if process_matches(running):
                terminate_group(running)
            require(not group_has_live_members(pid), "startup cleanup group still occupied")
            stopped = initial_state()
            stopped.update(fence=fence, updated_at=int(time.time()))
            write_state(state_path, stopped)
        except (ValueError, OSError, subprocess.SubprocessError):
            # The original launch error is raised. A retained starting or
            # running record permits exact-selection cleanup; do not erase it.
            pass
        raise
    return {"state": running, "shadow_only": True, "deployment_authorized": False}


def start(database, genesis, artifact_root, state_path, lock_path, workdir,
          role="candidate", workload_id=None, expected_policy=None, *, before_release=None, selected_approval=None):
    with SupervisorLock(lock_path):
        return start_locked(database, genesis, artifact_root, state_path, workdir,
                            role, read_state(state_path), workload_id, expected_policy,
                            before_release=before_release, selected_approval=selected_approval)


PROCESS_SELECTION_FIELDS = ("fence", "release_id", "pid", "process_start", "process_group")


def selected_process(state):
    """Copy a caller-observed identity; no later lookup may replace it."""
    require(type(state) is dict and all(key in state for key in PROCESS_SELECTION_FIELDS),
            "missing selected process identity")
    value = {key: state[key] for key in PROCESS_SELECTION_FIELDS}
    require(type(value["fence"]) is int and 0 < value["fence"] <= 2**63 - 1,
            "invalid selected process fence")
    require(type(value["release_id"]) is str and HEX.fullmatch(value["release_id"]),
            "invalid selected process release")
    require(type(value["pid"]) is int and value["pid"] > 1
            and type(value["process_group"]) is int and value["process_group"] == value["pid"]
            and type(value["process_start"]) is str and 0 < len(value["process_start"]) <= 256,
            "invalid selected process identity")
    return value


def process_selection_matches(state, expected):
    """Pure comparison; also used for service monitoring without signals."""
    selection = selected_process(expected)
    return all(type(state.get(key)) is type(value) and state.get(key) == value
               for key, value in selection.items())


def require_selected_process(state, expected, *, allow_stopped=False):
    """Must run under the same supervisor lock as the mutation."""
    if expected is None:
        return
    selection = selected_process(expected)
    require(state["fence"] == selection["fence"], "selected shadow fence changed")
    if state["phase"] == "stopped":
        require(allow_stopped and not group_has_live_members(selection["process_group"]),
                "selected shadow is stopped but its process group is not verified absent")
    else:
        require(process_selection_matches(state, selection), "selected shadow process identity changed")


def selected_input(args):
    """Read a separately pinned exact selection; never discover a new child."""
    path = getattr(args, "expected_process", None)
    pin = getattr(args, "expected_process_sha256", None)
    require((path is None) == (pin is None), "complete process selection required")
    if path is None:
        return nullcontext(None)
    return audit.pinned_regular(path, 4096, pin)


def decode_selection(pinned):
    if pinned is None:
        return None
    raw, _ = pinned
    value = audit.parse(raw, 4096)
    require(type(value) is dict and set(value) == set(PROCESS_SELECTION_FIELDS),
            "unexpected process selection fields")
    require(raw == audit.canonical(value), "noncanonical process selection")
    return selected_process(value)


def switch_shadow(database, genesis, artifact_root, state_path, lock_path, workdir,
                  role, workload_id=None, expected_policy=None, expected_process=None, *, selected_approval=None):
    """Stop the fenced shadow and start the selected role under one lock.

    When expected_policy is supplied, the exact journal snapshot is checked
    before stopping the old process and again by start_locked before launch.
    """
    with SupervisorLock(lock_path):
        observed_policy = inspect_policy(database, genesis, selected_approval)
        if expected_policy is not None:
            require(observed_policy == expected_policy,
                    "canary policy changed before fenced shadow switch")
        selected = select_release(observed_policy, role)
        artifact_paths(artifact_root, selected)
        state = read_state(state_path)
        require(state["fence"] + 1 <= 2**63 - 1, "fencing generation exhausted")
        require_selected_process(state, expected_process)
        if state["phase"] != "stopped":
            require(process_matches(state), "recorded shadow process is absent or has been replaced")
            stopping = dict(state, phase="stopping", updated_at=int(time.time()))
            write_state(state_path, stopping)
            terminate_group(stopping)
            stopped = initial_state()
            stopped.update(fence=state["fence"], updated_at=int(time.time()))
            write_state(state_path, stopped)
            state = stopped
        return start_locked(database, genesis, artifact_root, state_path, workdir,
                            role, state, workload_id, expected_policy, selected_approval=selected_approval)


def stop(state_path, lock_path, *, expected_process=None):
    with SupervisorLock(lock_path):
        state = read_state(state_path)
        require_selected_process(state, expected_process, allow_stopped=True)
        if state["phase"] == "stopped":
            return {"state": state, "already_stopped": True,
                    "shadow_only": True, "deployment_authorized": False}
        if process_matches(state):
            stopping = dict(state, phase="stopping", updated_at=int(time.time()))
            write_state(state_path, stopping)
            action = terminate_group(stopping)
        else:
            # Only an independently retained exact selection can reconcile
            # a dead leader. Never signal a group without a matching leader.
            require(expected_process is not None
                    and not group_has_live_members(state["process_group"]),
                    "recorded shadow process is absent or has been replaced")
            action = "already_stopped"
        stopped = initial_state()
        stopped.update(fence=state["fence"], updated_at=int(time.time()))
        write_state(state_path, stopped)
        return {"state": stopped, "stop_action": action,
                "shadow_only": True, "deployment_authorized": False}


def recover(state_path, lock_path):
    """Clear a stale record only after proving its recorded PID is not the same process."""
    with SupervisorLock(lock_path):
        state = read_state(state_path)
        if state["phase"] == "stopped":
            return {"state": state, "already_stopped": True,
                    "shadow_only": True, "deployment_authorized": False}
        require(not process_matches(state),
                "recorded shadow process is still alive; refusing recovery")
        stopped = initial_state()
        stopped.update(fence=state["fence"], updated_at=int(time.time()))
        write_state(state_path, stopped)
        return {"state": stopped, "stale_process_cleared": True,
                "shadow_only": True, "deployment_authorized": False}


def status(state_path, lock_path):
    with SupervisorLock(lock_path):
        state = read_state(state_path)
        alive = process_matches(state)
        return {"state": state, "process_alive": alive,
                "shadow_only": True, "deployment_authorized": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, required=True)
    parser.add_argument("--genesis-release", type=Path, required=True)
    parser.add_argument("--artifact-root", type=Path, required=True)
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--lock", type=Path, required=True)
    parser.add_argument("--workdir", type=Path, required=True)
    sub = parser.add_subparsers(dest="action", required=True)
    start_cmd = sub.add_parser("start-shadow")
    start_cmd.add_argument("--role", choices=("stable", "candidate"), default="candidate")
    start_cmd.add_argument("--workload-id")
    stop_cmd = sub.add_parser("stop-shadow")
    sub.add_parser("recover-stale")
    switch_cmd = sub.add_parser("switch-shadow", help="fenced shadow-only process switch")
    switch_cmd.add_argument("--role", choices=("stable", "candidate"), required=True)
    switch_cmd.add_argument("--workload-id")
    for command in (stop_cmd, switch_cmd):
        command.add_argument("--expected-process", type=Path)
        command.add_argument("--expected-process-sha256")
    sub.add_parser("status")
    args = parser.parse_args()
    try:
        genesis = release(read_document(args.genesis_release))
        if args.action == "start-shadow":
            result = start(args.database, genesis, args.artifact_root, args.state,
                           args.lock, args.workdir, args.role, args.workload_id)
        elif args.action == "stop-shadow":
            with selected_input(args) as pinned:
                expected = decode_selection(pinned)
            result = stop(args.state, args.lock, expected_process=expected)
        elif args.action == "recover-stale":
            result = recover(args.state, args.lock)
        elif args.action == "switch-shadow":
            with selected_input(args) as pinned:
                expected = decode_selection(pinned)
            result = switch_shadow(args.database, genesis, args.artifact_root,
                                   args.state, args.lock, args.workdir, args.role, args.workload_id,
                                   expected_process=expected)
        else:
            result = status(args.state, args.lock)
        print(canonical(result))
        return 0
    except (ValueError, TypeError, KeyError, OSError, sqlite3.Error,
            subprocess.SubprocessError, RecursionError):
        print("shadow supervisor operation refused", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
