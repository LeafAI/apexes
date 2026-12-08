"""Run one fenced, shadow-only canary workload under a systemd watchdog."""

import argparse
import errno
import json
import os
import signal
import socket
import stat
import sys
import threading
import time
from pathlib import Path

import canary_supervisor as supervisor
from canary_release import (
    IDENT,
    Journal,
    approval_selection,
    require_selected_approval,
    canonical,
    identity,
    read_document,
    release,
    require,
)
from production_release_gate import identity as file_identity
from production_release_gate import unique_pairs

MAX_CONFIG_BYTES = 32 * 1024
MAX_NOTIFY_BYTES = 4096
MAX_WATCHDOG_USEC = 600_000_000
CONFIG_FIELDS = {
    "schema_version",
    "workload_id",
    "role",
    "database",
    "genesis_release",
    "artifact_root",
    "state_root",
    "lock_root",
    "work_root",
    "poll_interval_ms",
}


def _directory_identity(info):
    return (
        info.st_dev,
        info.st_ino,
        info.st_uid,
        stat.S_IMODE(info.st_mode),
        info.st_mtime_ns,
        info.st_ctime_ns,
    )


def read_config(path):
    """Read one owner-only systemd workload config without following links."""
    path = Path(path).absolute()
    parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        parent_before = os.fstat(parent)
        require(
            stat.S_ISDIR(parent_before.st_mode)
            and parent_before.st_uid in (0, os.getuid())
            and parent_before.st_mode & 0o022 == 0,
            "systemd workload config directory must be owner-controlled",
        )
        descriptor = os.open(
            path.name,
            os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | getattr(os, "O_CLOEXEC", 0),
            dir_fd=parent,
        )
        try:
            before = os.fstat(descriptor)
            require(
                stat.S_ISREG(before.st_mode)
                and before.st_uid == os.getuid()
                and before.st_nlink == 1
                and before.st_mode & 0o077 == 0,
                "systemd workload config must be a private singly-linked owner file",
            )
            require(
                0 < before.st_size <= MAX_CONFIG_BYTES, "invalid systemd config size"
            )
            data = bytearray()
            while len(data) <= MAX_CONFIG_BYTES:
                block = os.read(descriptor, min(8192, MAX_CONFIG_BYTES + 1 - len(data)))
                if not block:
                    break
                data.extend(block)
            after = os.fstat(descriptor)
            named = os.stat(path.name, dir_fd=parent, follow_symlinks=False)
            parent_after = os.fstat(parent)
            require(
                file_identity(before) == file_identity(after) == file_identity(named),
                "systemd workload config identity changed",
            )
            require(
                _directory_identity(parent_before)
                == _directory_identity(parent_after)
                == _directory_identity(path.parent.lstat()),
                "systemd workload config directory changed",
            )
            require(0 < len(data) <= MAX_CONFIG_BYTES, "invalid systemd config bytes")
        finally:
            os.close(descriptor)
    finally:
        os.close(parent)
    try:
        value = json.loads(
            bytes(data).decode("utf-8"),
            object_pairs_hook=unique_pairs,
            parse_float=lambda _item: (_ for _ in ()).throw(
                ValueError("noninteger config")
            ),
            parse_constant=lambda _item: (_ for _ in ()).throw(
                ValueError("invalid config number")
            ),
        )
    except (UnicodeError, json.JSONDecodeError) as error:
        raise ValueError("invalid systemd workload config JSON") from error
    require(
        canonical(value).encode("utf-8") == bytes(data), "noncanonical systemd config"
    )
    validate_config(value)
    return value


def _absolute_path(value, label):
    require(type(value) is str and 1 <= len(value) <= 2048, f"invalid {label} path")
    path = Path(value)
    require(
        path.is_absolute() and ".." not in path.parts,
        f"{label} path must be absolute and normalized",
    )
    require(str(path) == value, f"{label} path is not canonical")
    return path


def validate_config(value):
    require(type(value) is dict, "invalid systemd config fields")
    schema = value.get("schema_version")
    require(type(schema) is int, "unsupported systemd workload config")
    selection = None
    if schema == 1:
        require(set(value) == CONFIG_FIELDS, "invalid systemd config fields")
        follow_policy = False
    elif schema in (2, 3):
        extra = {"follow_policy"} if schema == 2 else {"follow_policy", "approval_selection"}
        require(
            set(value) == CONFIG_FIELDS | extra,
            "invalid systemd config fields",
        )
        require(
            type(value["follow_policy"]) is bool,
            "follow_policy must be an explicit boolean",
        )
        follow_policy = value["follow_policy"]
        if schema == 3:
            require(follow_policy, "approval selection requires policy-following mode")
            selection = approval_selection(value["approval_selection"])
    else:
        raise ValueError("unsupported systemd workload config")
    require(
        type(value["workload_id"]) is str and IDENT.fullmatch(value["workload_id"]),
        "invalid systemd workload identity",
    )
    require(value["role"] in ("stable", "candidate"), "invalid shadow release role")
    require(
        not follow_policy or value["role"] == "stable",
        "policy-following service must follow the stable role",
    )
    require(
        type(value["poll_interval_ms"]) is int
        and 100 <= value["poll_interval_ms"] <= 5000,
        "systemd service polling interval is outside its bound",
    )
    result = dict(value)
    result["follow_policy"] = follow_policy
    result["approval_selection"] = selection
    for name in (
        "database",
        "genesis_release",
        "artifact_root",
        "state_root",
        "lock_root",
        "work_root",
    ):
        result[name] = _absolute_path(value[name], name)
    writable_roots = (result["state_root"], result["lock_root"], result["work_root"])
    require(
        len(set(writable_roots)) == len(writable_roots),
        "systemd state, lock and work roots must be distinct",
    )
    for left in writable_roots:
        require(
            not any(
                left in right.parents or right in left.parents
                for right in writable_roots
                if right != left
            ),
            "systemd state, lock and work roots must not overlap",
        )
    return result


def notify_systemd(message, environ=None):
    """Send a bounded sd_notify datagram to the service manager."""
    environ = os.environ if environ is None else environ
    address = environ.get("NOTIFY_SOCKET")
    require(
        type(address) is str and address and len(address.encode()) <= 107,
        "systemd notify socket is unavailable",
    )
    require(
        message.isascii() and 0 < len(message) <= MAX_NOTIFY_BYTES,
        "invalid systemd notification",
    )
    if address.startswith("@"):
        address = "\0" + address[1:]
    require(
        address.startswith(("/", "\0")),
        "systemd notify socket must be local",
    )
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as channel:
        channel.settimeout(1.0)
        channel.connect(address)
        channel.sendall(message.encode("ascii"))
    return True


def watchdog_interval(environ=None):
    environ = os.environ if environ is None else environ
    raw = environ.get("WATCHDOG_USEC")
    if raw is None:
        return None
    require(raw.isdigit(), "invalid systemd watchdog interval")
    microseconds = int(raw)
    require(
        0 < microseconds <= MAX_WATCHDOG_USEC,
        "systemd watchdog interval is outside its bound",
    )
    expected_pid = environ.get("WATCHDOG_PID")
    if expected_pid is not None:
        require(
            expected_pid.isdigit() and int(expected_pid) == os.getpid(),
            "systemd watchdog is assigned to a different process",
        )
    return microseconds / 2_000_000


def _ensure_private_directory(path, *, create):
    """Create/verify a private directory by walking every component no-follow."""
    path = Path(path)
    require(
        path.is_absolute() and ".." not in path.parts,
        "systemd directory path must be absolute and normalized",
    )
    descriptor = os.open("/", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        for index, component in enumerate(path.parts[1:]):
            final = index == len(path.parts) - 2
            try:
                child = os.open(
                    component,
                    os.O_RDONLY
                    | os.O_DIRECTORY
                    | os.O_NOFOLLOW
                    | getattr(os, "O_CLOEXEC", 0),
                    dir_fd=descriptor,
                )
            except FileNotFoundError:
                require(create, "systemd state/work directory does not exist")
                try:
                    os.mkdir(component, mode=0o700, dir_fd=descriptor)
                except FileExistsError:
                    # Another workload may have safely created this shared
                    # private root at the same time; validate it after opening.
                    pass
                child = os.open(
                    component,
                    os.O_RDONLY
                    | os.O_DIRECTORY
                    | os.O_NOFOLLOW
                    | getattr(os, "O_CLOEXEC", 0),
                    dir_fd=descriptor,
                )
            info = os.fstat(child)
            require(
                stat.S_ISDIR(info.st_mode), "systemd path component is not a directory"
            )
            if final:
                require(
                    info.st_uid == os.getuid() and info.st_mode & 0o077 == 0,
                    "systemd state/work directories must be private owner directories",
                )
            else:
                mode = info.st_mode
                safe_private_parent = mode & 0o022 == 0
                safe_sticky_shared_parent = (
                    info.st_uid == 0
                    and mode & stat.S_ISVTX != 0
                    and mode & stat.S_IWOTH != 0
                )
                require(
                    safe_private_parent or safe_sticky_shared_parent,
                    "systemd path parent must be private or root-owned sticky shared storage",
                )
            os.close(descriptor)
            descriptor = child
        return path
    finally:
        os.close(descriptor)


def workload_paths(config, *, create=True, create_workdir=True):
    instance = config["workload_id"]
    state_root = _ensure_private_directory(config["state_root"], create=create)
    lock_root = _ensure_private_directory(config["lock_root"], create=create)
    work_root = _ensure_private_directory(config["work_root"], create=create)
    workdir = work_root / instance
    if create and create_workdir:
        try:
            workdir.mkdir(mode=0o700)
        except FileExistsError:
            pass
    if workdir.exists() or workdir.is_symlink():
        info = workdir.lstat()
        require(
            stat.S_ISDIR(info.st_mode)
            and info.st_uid == os.getuid()
            and info.st_mode & 0o077 == 0,
            "systemd workload workdir must be private and owner-controlled",
        )
    else:
        require(not create_workdir, "systemd workload workdir was not created")
    return (
        state_root / f"{instance}.json",
        lock_root / f"{instance}.lock",
        workdir,
    )


def _validate_stable_change(policy_state, change, selection):
    """Require the replay-verified event to carry the trusted 2-party receipt."""
    require(
        type(change) is dict
        and set(change) == {"generation", "operation", "command", "stable"}
        and type(change["generation"]) is int
        and 1 <= change["generation"] <= policy_state["generation"]
        and type(change["operation"]) is str
        and IDENT.fullmatch(change["operation"]),
        "stable release changed without a retained policy event",
    )
    command = change["command"]
    require(
        type(command) is dict and command.get("kind") in ("promote", "rollback"),
        "stable release changed outside promotion or rollback",
    )
    receipt = command.get("approval_verification")
    require(
        type(receipt) is dict
        and receipt.get("approval_verified") is True
        and receipt.get("deployment_authorized") is False
        and receipt.get("journal_mutated") is False,
        "stable release change lacks independently verified approval",
    )
    require(
        type(command.get("generation")) is int
        and receipt.get("generation") == command["generation"]
        and receipt.get("operation") == change["operation"]
        and change["generation"] == command["generation"] + 1,
        "stable release approval does not bind its journal event",
    )
    require(
        release(change["stable"]) == policy_state["stable"],
        "stable release approval does not match the current policy",
    )
    require_selected_approval(command, selection)
    return receipt


def _stable_policy_snapshot(config, genesis, policy_reader):
    reader = policy_reader or Journal.inspect_existing_with_stable_change
    state, change = reader(config["database"], genesis,
                           selected_approval=config["approval_selection"])
    require(
        type(state) is dict
        and type(state.get("generation")) is int
        and state["generation"] >= 0
        and "stable" in state
        and release(state["stable"]) == state["stable"],
        "invalid policy snapshot",
    )
    # A rollback to genesis is still a selected policy change. On restart,
    # validate its event even if the resulting release equals genesis.
    if change is not None or state["stable"] != genesis:
        _validate_stable_change(state, change, config["approval_selection"])
    return state, change


def assert_network_sandbox(*, socket_factory=socket.socket):
    """Require the systemd AF_UNIX-only socket policy before starting a child.

    The service unit also places the process in a private network namespace.
    This active check verifies the kernel-enforced address-family restriction
    from the actual service context; an ordinary host process must fail closed.
    """
    for family in (socket.AF_INET, socket.AF_INET6):
        try:
            probe = socket_factory(family, socket.SOCK_STREAM)
        except OSError as error:
            if error.errno in (errno.EAFNOSUPPORT, errno.EPERM, errno.EACCES):
                continue
            raise ValueError("cannot verify canary network sandbox") from error
        else:
            try:
                probe.close()
            finally:
                raise ValueError("canary service permits an Internet socket family")


def run_service(
    config,
    instance,
    *,
    notify=notify_systemd,
    stop_event=None,
    supervisor_api=supervisor,
    environ=None,
    monotonic=time.monotonic,
    policy_reader=None,
):
    """Start and monitor one fenced shadow; systemd owns restart/kill boundaries."""
    assert_network_sandbox()
    config = validate_config(config)
    require(
        instance == config["workload_id"],
        "systemd instance does not match workload config",
    )
    require(not config["follow_policy"] or config["approval_selection"] is not None,
            "policy-following service requires schema v3 with independent approval selection")
    stop_event = stop_event or threading.Event()
    environ = os.environ if environ is None else environ
    state_path, lock_path, workdir = workload_paths(config)
    genesis = release(read_document(config["genesis_release"]))
    follow_policy = config["follow_policy"]
    active_policy = None
    if follow_policy:
        active_policy, _last_change = _stable_policy_snapshot(
            config, genesis, policy_reader
        )
    start_kwargs = {"expected_policy": active_policy,
                    "selected_approval": config["approval_selection"]} if follow_policy else {}
    poll_seconds = config["poll_interval_ms"] / 1000
    watchdog_seconds = watchdog_interval(environ)
    tick = (
        min(poll_seconds, watchdog_seconds)
        if watchdog_seconds is not None
        else poll_seconds
    )
    started = supervisor_api.start(
        config["database"],
        genesis,
        config["artifact_root"],
        state_path,
        lock_path,
        workdir,
        "stable" if follow_policy else config["role"],
        config["workload_id"],
        **start_kwargs,
    )
    initial = started["state"]
    owned = supervisor.selected_process(initial)
    try:
        if follow_policy:
            require(
                started.get("shadow_only") is True
                and started.get("deployment_authorized") is False
                and initial.get("release_id") == identity(active_policy["stable"]),
                "initial policy-following child did not start the selected shadow stable release",
            )
        fence = owned["fence"]
        observed = supervisor_api.status(state_path, lock_path)
        require(
            observed["process_alive"] is True
            and supervisor.process_selection_matches(observed["state"], owned)
            and observed["state"]["phase"] == "running",
            "shadow child did not remain healthy through systemd startup",
        )
        require(
            notify(f"READY=1\nSTATUS=shadow workload {instance} fence {fence}"),
            "systemd did not accept READY notification",
        )
        next_watchdog = (
            monotonic() + watchdog_seconds if watchdog_seconds is not None else None
        )
        while not stop_event.wait(tick):
            observed = supervisor_api.status(state_path, lock_path)
            state = observed["state"]
            if (
                observed["process_alive"] is not True
                or not supervisor.process_selection_matches(state, owned)
                or state["phase"] != "running"
            ):
                notify(f"STATUS=shadow workload {instance} exited or lost its fence")
                return 1
            if follow_policy:
                next_policy, last_change = _stable_policy_snapshot(
                    config, genesis, policy_reader
                )
                if next_policy != active_policy:
                    if next_policy["stable"] != active_policy["stable"]:
                        _validate_stable_change(next_policy, last_change, config["approval_selection"])
                        switched = supervisor_api.switch_shadow(
                            config["database"],
                            genesis,
                            config["artifact_root"],
                            state_path,
                            lock_path,
                            workdir,
                            "stable",
                            config["workload_id"],
                            expected_policy=next_policy,
                            expected_process=owned,
                            selected_approval=config["approval_selection"],
                        )
                        next_state = switched["state"]
                        require(
                            switched.get("shadow_only") is True
                            and switched.get("deployment_authorized") is False
                            and next_state.get("phase") == "running"
                            and type(next_state.get("fence")) is int
                            and next_state["fence"] > fence
                            and next_state.get("release_id")
                            == identity(next_policy["stable"]),
                            "policy-following shadow switch did not establish the selected fenced release",
                        )
                        # The switch returned an exact newly owned child.
                        # Adopt that selection before post-switch checks so
                        # cleanup can stop it, but never an intervening replacement.
                        owned = supervisor.selected_process(next_state)
                        observed = supervisor_api.status(state_path, lock_path)
                        require(
                            observed["process_alive"] is True
                            and observed["state"].get("phase") == "running"
                            and supervisor.process_selection_matches(observed["state"], owned),
                            "policy-following shadow child failed post-switch verification",
                        )
                        fence = owned["fence"]
                        require(
                            notify(
                                f"STATUS=shadow workload {instance} follows approved stable release fence {fence}"
                            ),
                            "systemd rejected policy-following status",
                        )
                    active_policy = next_policy
            now = monotonic()
            if next_watchdog is not None and now >= next_watchdog:
                require(notify("WATCHDOG=1"), "systemd watchdog notification failed")
                next_watchdog = now + watchdog_seconds
        notify("STOPPING=1")
        supervisor_api.stop(state_path, lock_path, expected_process=owned)
        notify(f"STATUS=shadow workload {instance} stopped cleanly")
        return 0
    except BaseException:
        # Stop compares the owned PID, start token, group and fence under
        # its mutation lock; it cannot adopt a replacement for cleanup.
        # If the child is already dead or has been replaced it refuses safely;
        # systemd's cgroup cleanup and ExecStopPost then recover stale state.
        try:
            supervisor_api.stop(state_path, lock_path, expected_process=owned)
        except (OSError, ValueError, TypeError, KeyError, RuntimeError):
            pass
        raise


def recover_stale(config, instance, *, supervisor_api=supervisor):
    config = validate_config(config)
    require(
        instance == config["workload_id"],
        "systemd instance does not match workload config",
    )
    state_path, lock_path, _workdir = workload_paths(
        config, create=True, create_workdir=False
    )
    return supervisor_api.recover(state_path, lock_path)


def status(config, instance, *, supervisor_api=supervisor):
    config = validate_config(config)
    require(
        instance == config["workload_id"],
        "systemd instance does not match workload config",
    )
    state_path, lock_path, _workdir = workload_paths(
        config, create=False, create_workdir=False
    )
    return supervisor_api.status(state_path, lock_path)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    sub = parser.add_subparsers(dest="action", required=True)
    for action in ("run", "recover-stale", "status"):
        command = sub.add_parser(action)
        command.add_argument("--instance", required=True)
    args = parser.parse_args(argv)
    try:
        config = read_config(args.config)
        if args.action == "run":
            stopped = threading.Event()
            signal.signal(signal.SIGTERM, lambda *_: stopped.set())
            signal.signal(signal.SIGINT, lambda *_: stopped.set())
            result = run_service(config, args.instance, stop_event=stopped)
            return result
        if args.action == "recover-stale":
            result = recover_stale(config, args.instance)
        else:
            result = status(config, args.instance)
        sys.stdout.buffer.write(canonical(result).encode("utf-8"))
        return 0
    except (
        OSError,
        ValueError,
        TypeError,
        KeyError,
        RuntimeError,
        RecursionError,
    ) as error:
        print(f"systemd canary service refused: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
