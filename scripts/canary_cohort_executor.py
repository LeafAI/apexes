#!/usr/bin/env python3
"""Start and fence a bounded cohort of explicitly shadow-only canary workloads.

This joins the immutable offline cohort assignment to the existing per-process
supervisor. It never routes live orders, changes a live service, or authorizes a
deployment. Every child is started with shadow-only/order-disabled controls.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import sqlite3
import stat
import subprocess
import sys
import time

import canary_routing as routing
import canary_supervisor as supervisor
from canary_release import HEX, IDENT, Journal, canonical, read_document, release, require
from production_release_gate import identity as file_identity, unique_pairs

MAX_EXECUTORS = 64
MAX_RECEIPT = 1024 * 1024
PHASES = {"starting", "running", "stopping", "stopped", "failed", "partial-stop"}


def reject_number(_value):
    raise ValueError("noninteger cohort receipt number")


def directory_identity(info):
    return (info.st_dev, info.st_ino, info.st_uid, stat.S_IMODE(info.st_mode))


def private_directory(path):
    path = Path(path).absolute()
    info = path.lstat()
    require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.getuid()
            and info.st_mode & 0o077 == 0,
            "cohort directories must be private owner-controlled directories")
    return path


def create_private_child(parent, name):
    parent = private_directory(parent)
    require(isinstance(name, str) and IDENT.fullmatch(name), "invalid private directory name")
    parent_fd = os.open(parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        before = directory_identity(os.fstat(parent_fd))
        os.mkdir(name, 0o700, dir_fd=parent_fd)
        child_fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                           dir_fd=parent_fd)
        try:
            info = os.fstat(child_fd)
            require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.getuid()
                    and info.st_mode & 0o077 == 0,
                    "created cohort directory is not private")
            require(before == directory_identity(os.fstat(parent_fd))
                    == directory_identity(parent.lstat()),
                    "cohort directory parent changed")
        finally:
            os.close(child_fd)
    finally:
        os.close(parent_fd)
    return parent / name


def workload_key(workload_id):
    require(isinstance(workload_id, str) and IDENT.fullmatch(workload_id),
            "invalid shadow workload identity")
    return hashlib.sha256(workload_id.encode("utf-8")).hexdigest()[:32]


def workload_paths(cohort_dir, work_cohort_dir, workload_id):
    key = workload_key(workload_id)
    directory = Path(cohort_dir) / "workloads" / key
    workdir = Path(work_cohort_dir) / key if work_cohort_dir is not None else None
    return directory / "state.json", directory / "supervisor.lock", workdir


def empty_workload(assignment):
    return {
        "workload_id": assignment["workload_id"],
        "role": assignment["role"],
        "release_id": assignment["release_id"],
        "started": False,
        "fence": 0,
        "pid": None,
        "process_start": None,
        "process_group": None,
        "stop_action": None,
    }


def validate_workload(value):
    fields = {"workload_id", "role", "release_id", "started", "fence", "pid",
              "process_start", "process_group", "stop_action"}
    require(type(value) is dict and set(value) == fields, "invalid cohort workload fields")
    require(isinstance(value["workload_id"], str) and IDENT.fullmatch(value["workload_id"]),
            "invalid cohort workload identity")
    require(value["role"] in ("stable", "candidate"), "invalid cohort workload role")
    require(isinstance(value["release_id"], str) and HEX.fullmatch(value["release_id"]),
            "invalid cohort workload release")
    require(type(value["started"]) is bool, "invalid cohort workload started flag")
    require(type(value["fence"]) is int and 0 <= value["fence"] <= 2**63 - 1,
            "invalid cohort workload fence")
    if value["pid"] is None:
        require(value["process_start"] is None and value["process_group"] is None
                and not value["started"] and value["fence"] == 0
                and value["stop_action"] is None, "incomplete cohort process identity")
    else:
        supervisor.selected_process(value)
    require(value["stop_action"] in (None, "terminated", "killed", "already_stopped"),
            "invalid cohort stop action")
    require((value["started"] and value["stop_action"] is None)
            or (not value["started"] and (value["pid"] is None or value["stop_action"] is not None)),
            "inconsistent cohort process lifecycle")
    return value


def validate_receipt(value, cohort_id):
    fields = {"schema_version", "cohort_id", "phase", "generation",
              "policy_state_sha256", "manifest_sha256", "assignments_sha256",
              "stable_release_id", "candidate_release_id", "basis_points",
              "candidate_count", "stable_count", "created_at", "updated_at",
              "workloads", "failure", "stop_errors", "shadow_only",
              "deployment_authorized", "execution_authorized"}
    require(type(value) is dict and set(value) == fields, "invalid cohort receipt fields")
    require(type(value["schema_version"]) is int and value["schema_version"] == 1,
            "unsupported cohort receipt schema")
    require(value["cohort_id"] == cohort_id and IDENT.fullmatch(value["cohort_id"]),
            "cohort receipt identity mismatch")
    require(value["phase"] in PHASES, "invalid cohort receipt phase")
    require(type(value["generation"]) is int and 0 <= value["generation"] <= 10000,
            "invalid cohort generation")
    for key in ("policy_state_sha256", "manifest_sha256", "assignments_sha256"):
        require(isinstance(value[key], str) and HEX.fullmatch(value[key]),
                f"invalid cohort {key}")
    require(isinstance(value["stable_release_id"], str) and HEX.fullmatch(value["stable_release_id"]),
            "invalid stable release identity")
    candidate = value["candidate_release_id"]
    require(candidate is None or (isinstance(candidate, str) and HEX.fullmatch(candidate)),
            "invalid candidate release identity")
    require(type(value["basis_points"]) is int and 0 <= value["basis_points"] <= 10000,
            "invalid cohort basis points")
    require(type(value["candidate_count"]) is int and 0 <= value["candidate_count"] <= MAX_EXECUTORS,
            "invalid candidate workload count")
    require(type(value["stable_count"]) is int and 0 <= value["stable_count"] <= MAX_EXECUTORS,
            "invalid stable workload count")
    require(type(value["created_at"]) is int and value["created_at"] > 0
            and type(value["updated_at"]) is int and value["updated_at"] >= value["created_at"],
            "invalid cohort receipt timestamps")
    workloads = value["workloads"]
    require(type(workloads) is list and 0 < len(workloads) <= MAX_EXECUTORS,
            "invalid cohort workload count")
    for workload in workloads:
        validate_workload(workload)
    ids = [workload["workload_id"] for workload in workloads]
    require(len(set(ids)) == len(ids), "duplicate cohort workload identity")
    require(sum(item["role"] == "candidate" for item in workloads) == value["candidate_count"]
            and sum(item["role"] == "stable" for item in workloads) == value["stable_count"],
            "cohort role counts do not match workload assignments")
    assignments = [{"workload_id": item["workload_id"], "role": item["role"],
                    "release_id": item["release_id"]} for item in workloads]
    require(hashlib.sha256(canonical(assignments).encode()).hexdigest()
            == value["assignments_sha256"], "cohort assignment digest mismatch")
    require(all(item["release_id"] == (value["candidate_release_id"]
                if item["role"] == "candidate" else value["stable_release_id"])
                for item in workloads), "cohort release does not match assigned role")
    require(value["failure"] is None or (isinstance(value["failure"], str) and len(value["failure"]) <= 256),
            "invalid cohort failure marker")
    errors = value["stop_errors"]
    require(type(errors) is list and len(errors) <= MAX_EXECUTORS
            and all(isinstance(item, str) and len(item) <= 256 for item in errors),
            "invalid cohort stop errors")
    require(value["shadow_only"] is True and value["deployment_authorized"] is False
            and value["execution_authorized"] is False,
            "cohort executor only supports unauthorized shadow workloads")
    if value["phase"] == "running":
        require(all(item["started"] for item in workloads) and not errors
                and value["failure"] is None,
                "running cohort has an unstarted workload or failure marker")
    if value["phase"] == "stopped":
        require(not any(item["started"] for item in workloads) and not errors,
                "stopped cohort retains a running workload or stop error")
    if value["phase"] == "failed":
        require(not any(item["started"] for item in workloads) and value["failure"] is not None
                and not errors, "failed cohort retains a running workload or unresolved evidence")
    if value["phase"] == "partial-stop":
        require(bool(errors), "partial-stop cohort must retain unresolved stop evidence")
    return value


def receipt_path(state_root, cohort_id):
    require(isinstance(cohort_id, str) and IDENT.fullmatch(cohort_id), "invalid cohort id")
    return private_directory(state_root) / cohort_id / "cohort.json"


def read_receipt(path, cohort_id):
    path = Path(path).absolute()
    parent_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        parent_before = directory_identity(os.fstat(parent_fd))
        require(stat.S_ISDIR(os.fstat(parent_fd).st_mode)
                and os.fstat(parent_fd).st_uid == os.getuid()
                and os.fstat(parent_fd).st_mode & 0o077 == 0,
                "cohort receipt directory is not private")
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent_fd)
        try:
            before = os.fstat(fd)
            require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1
                    and before.st_uid == os.getuid() and before.st_mode & 0o077 == 0
                    and before.st_size <= MAX_RECEIPT,
                    "cohort receipt must be a bounded private regular file")
            data = bytearray()
            while len(data) <= MAX_RECEIPT:
                block = os.read(fd, min(8192, MAX_RECEIPT + 1 - len(data)))
                if not block:
                    break
                data.extend(block)
            after = os.fstat(fd)
            named = os.stat(path.name, dir_fd=parent_fd, follow_symlinks=False)
            require(file_identity(before) == file_identity(after) == file_identity(named),
                    "cohort receipt identity changed")
            require(parent_before == directory_identity(os.fstat(parent_fd))
                    == directory_identity(path.parent.lstat()),
                    "cohort receipt parent changed")
        finally:
            os.close(fd)
    finally:
        os.close(parent_fd)
    value = json.loads(bytes(data).decode("utf-8"), object_pairs_hook=unique_pairs,
                       parse_float=reject_number, parse_constant=reject_number)
    require(canonical(value).encode("utf-8") == bytes(data), "cohort receipt is not canonical")
    return validate_receipt(value, cohort_id)


def write_receipt(path, value, cohort_id, create=False):
    path = Path(path).absolute()
    validate_receipt(value, cohort_id)
    payload = canonical(value).encode("utf-8")
    require(len(payload) <= MAX_RECEIPT, "cohort receipt exceeds size limit")
    parent_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    temporary = f".cohort-{secrets.token_hex(12)}"
    try:
        parent_info = os.fstat(parent_fd)
        require(stat.S_ISDIR(parent_info.st_mode) and parent_info.st_uid == os.getuid()
                and parent_info.st_mode & 0o077 == 0, "cohort receipt directory is not private")
        parent_before = directory_identity(parent_info)
        existing = None
        try:
            fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent_fd)
        except FileNotFoundError:
            require(create, "cohort receipt disappeared")
        else:
            try:
                info = os.fstat(fd)
                require(not create and stat.S_ISREG(info.st_mode) and info.st_nlink == 1
                        and info.st_uid == os.getuid() and info.st_mode & 0o077 == 0,
                        "existing cohort receipt is not replaceable")
                existing = file_identity(info)
            finally:
                os.close(fd)
        fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                     0o600, dir_fd=parent_fd)
        try:
            offset = 0
            while offset < len(payload):
                offset += os.write(fd, payload[offset:])
            os.fsync(fd)
        finally:
            os.close(fd)
        if existing is None:
            os.link(temporary, path.name, src_dir_fd=parent_fd, dst_dir_fd=parent_fd,
                    follow_symlinks=False)
            os.unlink(temporary, dir_fd=parent_fd)
        else:
            current = os.stat(path.name, dir_fd=parent_fd, follow_symlinks=False)
            require(file_identity(current) == existing, "cohort receipt changed before update")
            os.replace(temporary, path.name, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
        os.fsync(parent_fd)
        final = os.stat(path.name, dir_fd=parent_fd, follow_symlinks=False)
        require(stat.S_ISREG(final.st_mode) and final.st_nlink == 1
                and final.st_uid == os.getuid() and final.st_mode & 0o077 == 0,
                "written cohort receipt is not private")
        require(parent_before == directory_identity(os.fstat(parent_fd))
                == directory_identity(path.parent.lstat()), "cohort receipt parent changed")
    finally:
        try:
            os.unlink(temporary, dir_fd=parent_fd)
        except FileNotFoundError:
            pass
        os.close(parent_fd)


def new_receipt(cohort_id, assignment, manifest_sha256):
    now = int(time.time())
    return {
        "schema_version": 1,
        "cohort_id": cohort_id,
        "phase": "starting",
        "generation": assignment["generation"],
        "policy_state_sha256": assignment["policy_state_sha256"],
        "manifest_sha256": manifest_sha256,
        "assignments_sha256": assignment["assignments_sha256"],
        "stable_release_id": assignment["stable_release_id"],
        "candidate_release_id": assignment["candidate_release_id"],
        "basis_points": assignment["basis_points"],
        "candidate_count": assignment["candidate_count"],
        "stable_count": assignment["stable_count"],
        "created_at": now,
        "updated_at": now,
        "workloads": [empty_workload(item) for item in assignment["assignments"]],
        "failure": None,
        "stop_errors": [],
        "shadow_only": True,
        "deployment_authorized": False,
        "execution_authorized": False,
    }


def record_prepared_process(entry, state):
    """Persist the exact selected identity while its execution gate is shut."""
    selected = supervisor.selected_process(state)
    require(state["phase"] == "starting" and selected["release_id"] == entry["release_id"],
            "supervisor prepared a different release than the cohort assignment")
    require(not entry["started"] and entry["pid"] is None and entry["fence"] == 0
            and selected["fence"] == 1, "cohort workload already has a selected process")
    entry.update(started=True, fence=selected["fence"], pid=selected["pid"],
                 process_start=selected["process_start"], process_group=selected["process_group"])


def require_running_process(entry, state):
    require(entry["started"] and state["phase"] == "running"
            and state_matches_entry(state, entry),
            "supervisor started a different release or process than the cohort assignment")


def state_matches_entry(state, entry):
    return (state["release_id"] == entry["release_id"]
            and state["fence"] == entry["fence"]
            and state["pid"] == entry["pid"]
            and state["process_start"] == entry["process_start"]
            and state["process_group"] == entry["process_group"])


def cohort_lock_path(state_root, cohort_id):
    require(isinstance(cohort_id, str) and IDENT.fullmatch(cohort_id), "invalid cohort id")
    return private_directory(state_root) / f".{cohort_id}.lock"


def inactive_state(entry, state_path, lock_path):
    """No adoption or signals for an unrecorded or already stopped entry."""
    try:
        private_directory(state_path.parent)
    except FileNotFoundError:
        require(entry["pid"] is None and entry["fence"] == 0,
                "recorded workload state directory missing")
        return supervisor.initial_state()
    with supervisor.SupervisorLock(lock_path):
        state = supervisor.read_state(state_path)
        require(state["phase"] == "stopped" and state["fence"] == entry["fence"],
                "unrecorded or replaced workload state requires reconciliation")
        require(entry["process_group"] is None
                or not supervisor.group_has_live_members(entry["process_group"]),
                "stopped workload group is still occupied")
        return state


def stop_started(receipt, cohort_dir):
    errors = []
    for entry in reversed(receipt["workloads"]):
        state_path, lock_path, _workdir = workload_paths(
            cohort_dir, None, entry["workload_id"])
        try:
            if not entry["started"]:
                inactive_state(entry, state_path, lock_path)
                continue
            # Compare the retained process identity under the same lock
            # that performs the signal and state transition. A prior read
            # outside that lock can race a replacement shadow process.
            result = supervisor.stop(
                state_path, lock_path, expected_process=supervisor.selected_process(entry))
            entry["started"] = False
            entry["stop_action"] = "already_stopped" if result.get("already_stopped") else result["stop_action"]
        except Exception as error:
            errors.append(f"{entry['workload_id']}: {type(error).__name__}")
    receipt["stop_errors"] = errors
    receipt["updated_at"] = max(int(time.time()), receipt["updated_at"])
    return errors


def cleanup_empty_directory(path):
    if path is None:
        return
    try:
        os.rmdir(path)
    except OSError:
        pass


def start_cohort(database, genesis, artifact_root, manifest_path, manifest_sha256,
                 state_root, work_root, cohort_id):
    require(isinstance(cohort_id, str) and IDENT.fullmatch(cohort_id), "invalid cohort id")
    state_root = private_directory(state_root)
    work_root = private_directory(work_root)
    require(state_root != work_root and state_root not in work_root.parents
            and work_root not in state_root.parents,
            "cohort state and work roots must be disjoint")
    lock_path = cohort_lock_path(state_root, cohort_id)
    cohort_dir = None
    work_cohort_dir = None
    receipt = None
    receipt_file = None
    policy = None
    with supervisor.SupervisorLock(lock_path):
        try:
            with routing.pinned_manifest(manifest_path, manifest_sha256) as manifest:
                policy = Journal.inspect_existing(database, genesis)
                assignment = routing.assign(policy, manifest)
                require(0 < len(assignment["assignments"]) <= MAX_EXECUTORS,
                        f"shadow cohort is limited to {MAX_EXECUTORS} workloads")
                cohort_dir = create_private_child(state_root, cohort_id)
                work_cohort_dir = create_private_child(work_root, cohort_id)
                create_private_child(cohort_dir, "workloads")
                receipt_file = cohort_dir / "cohort.json"
                receipt = new_receipt(cohort_id, assignment, manifest_sha256)
                write_receipt(receipt_file, receipt, cohort_id, create=True)
                for entry in receipt["workloads"]:
                    require(Journal.inspect_existing(database, genesis) == policy,
                            "canary policy changed during cohort startup")
                    key = workload_key(entry["workload_id"])
                    create_private_child(cohort_dir / "workloads", key)
                    workdir = create_private_child(work_cohort_dir, key)
                    state_path, per_workload_lock, _ = workload_paths(
                        cohort_dir, work_cohort_dir, entry["workload_id"])
                    def retain_prepared(state):
                        record_prepared_process(entry, state)
                        receipt["updated_at"] = max(int(time.time()), receipt["updated_at"])
                        write_receipt(receipt_file, receipt, cohort_id)

                    result = supervisor.start(
                        database, genesis, artifact_root, state_path, per_workload_lock,
                        workdir, entry["role"], entry["workload_id"], expected_policy=policy,
                        before_release=retain_prepared,
                    )
                    require_running_process(entry, result["state"])
                require(Journal.inspect_existing(database, genesis) == policy,
                        "canary policy changed before cohort startup completed")
            # The pinned-manifest context has now verified that its bytes and inode stayed fixed.
            require(Journal.inspect_existing(database, genesis) == policy,
                    "canary policy changed before cohort commit")
            receipt["phase"] = "running"
            receipt["updated_at"] = max(int(time.time()), receipt["updated_at"])
            write_receipt(receipt_file, receipt, cohort_id)
            return receipt
        except BaseException as error:
            if receipt is not None and cohort_dir is not None:
                errors = stop_started(receipt, cohort_dir)
                receipt["phase"] = "partial-stop" if errors else "failed"
                receipt["failure"] = type(error).__name__[:256]
                try:
                    write_receipt(receipt_file, receipt, cohort_id)
                except Exception:
                    pass
            else:
                cleanup_empty_directory(work_cohort_dir)
                if cohort_dir is not None:
                    cleanup_empty_directory(cohort_dir / "workloads")
                    cleanup_empty_directory(cohort_dir)
            raise


def stop_cohort(state_root, cohort_id):
    path = receipt_path(state_root, cohort_id)
    cohort_dir = path.parent
    with supervisor.SupervisorLock(cohort_lock_path(state_root, cohort_id)):
        receipt = read_receipt(path, cohort_id)
        if receipt["phase"] == "stopped":
            # Idempotence is conditional on every retained selection still
            # being inactive. An old false-stopped receipt must not hide a child.
            errors = stop_started(receipt, cohort_dir)
            if not errors:
                return read_receipt(path, cohort_id)
            receipt["phase"] = "partial-stop"
            write_receipt(path, receipt, cohort_id)
            return receipt
        receipt["phase"] = "stopping"
        receipt["updated_at"] = max(int(time.time()), receipt["updated_at"])
        write_receipt(path, receipt, cohort_id)
        errors = stop_started(receipt, cohort_dir)
        receipt["phase"] = "partial-stop" if errors else "stopped"
        receipt["updated_at"] = max(int(time.time()), receipt["updated_at"])
        write_receipt(path, receipt, cohort_id)
        return receipt


def status_cohort(state_root, cohort_id, database=None, genesis=None):
    path = receipt_path(state_root, cohort_id)
    cohort_dir = path.parent
    with supervisor.SupervisorLock(cohort_lock_path(state_root, cohort_id)):
        receipt = read_receipt(path, cohort_id)
        statuses = []
        for entry in receipt["workloads"]:
            state_path, lock_path, _ = workload_paths(cohort_dir, None, entry["workload_id"])
            observed = supervisor.status(state_path, lock_path)
            state = observed["state"]
            if not entry["started"]:
                group_empty = (entry["process_group"] is None
                               or not supervisor.group_has_live_members(entry["process_group"]))
                matches = (state["phase"] == "stopped" and state["fence"] == entry["fence"]
                           and group_empty)
            else:
                matches = state_matches_entry(state, entry) and observed["process_alive"]
            statuses.append({"workload_id": entry["workload_id"], "role": entry["role"],
                             "release_id": entry["release_id"], "process_alive": observed["process_alive"],
                             "receipt_matches": matches, "fence": state["fence"]})
        policy_current = None
        if database is not None and genesis is not None:
            current = Journal.inspect_existing(database, genesis)
            current_digest = hashlib.sha256(canonical(current).encode()).hexdigest()
            policy_current = (current["generation"] == receipt["generation"]
                              and current_digest == receipt["policy_state_sha256"])
        healthy = (receipt["phase"] == "running" and all(item["receipt_matches"] for item in statuses)
                   and policy_current is True)
        return {"receipt": receipt, "workloads": statuses, "policy_current": policy_current,
                "healthy": healthy, "shadow_only": True, "deployment_authorized": False,
                "execution_authorized": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-root", required=True, type=Path)
    parser.add_argument("--cohort-id", required=True)
    sub = parser.add_subparsers(dest="action", required=True)
    start = sub.add_parser("start")
    start.add_argument("--work-root", required=True, type=Path)
    start.add_argument("--database", required=True, type=Path)
    start.add_argument("--genesis-release", required=True, type=Path)
    start.add_argument("--artifact-root", required=True, type=Path)
    start.add_argument("--manifest", required=True, type=Path)
    start.add_argument("--manifest-sha256", required=True)
    stop = sub.add_parser("stop")
    status = sub.add_parser("status")
    status.add_argument("--database", type=Path)
    status.add_argument("--genesis-release", type=Path)
    args = parser.parse_args()
    try:
        if args.action == "start":
            result = start_cohort(args.database, release(read_document(args.genesis_release)),
                                  args.artifact_root, args.manifest, args.manifest_sha256,
                                  args.state_root, args.work_root, args.cohort_id)
        elif args.action == "stop":
            result = stop_cohort(args.state_root, args.cohort_id)
        else:
            genesis = release(read_document(args.genesis_release)) if args.genesis_release else None
            require((args.database is None) == (genesis is None),
                    "status requires both database and genesis release for policy freshness")
            result = status_cohort(args.state_root, args.cohort_id,
                                   database=args.database, genesis=genesis)
        print(canonical(result))
        return 0
    except (ValueError, TypeError, KeyError, OSError, sqlite3.Error,
            subprocess.SubprocessError, RecursionError):
        print("shadow cohort operation refused", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
