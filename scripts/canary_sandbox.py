#!/usr/bin/env python3
"""Verify the static systemd sandbox contract for shadow-only canary services.

This verifier reads a unit file and checks the exact network and resource
boundaries expected by the canary supervisor. It does not query a running
systemd manager, inspect namespaces/cgroups, authenticate deployment approval,
or authorize live trading.
"""
import argparse
import json
import os
from pathlib import Path
import stat
import sys

MAX_UNIT_BYTES = 64 * 1024
UNIT = Path(__file__).parents[1] / "deploy/systemd/apexes-canary-shadow@.service"
REQUIRED = {
    "[Unit]": {
        "StartLimitIntervalSec": "60",
        "StartLimitBurst": "3",
    },
    "[Service]": {
        "Type": "notify",
        "NotifyAccess": "main",
        "User": "apexes",
        "Group": "apexes",
        "UMask": "0077",
        "Restart": "on-failure",
        "RestartSec": "5s",
        "TimeoutStartSec": "30s",
        "TimeoutStopSec": "15s",
        "WatchdogSec": "20s",
        "KillMode": "mixed",
        "SendSIGKILL": "yes",
        "NoNewPrivileges": "yes",
        "PrivateTmp": "yes",
        "PrivateDevices": "yes",
        "PrivateNetwork": "yes",
        "ProtectSystem": "strict",
        "ProtectHome": "yes",
        "ProtectClock": "yes",
        "ProtectHostname": "yes",
        "ProtectKernelTunables": "yes",
        "ProtectKernelModules": "yes",
        "ProtectKernelLogs": "yes",
        "ProtectControlGroups": "yes",
        "ProtectProc": "invisible",
        "ProcSubset": "pid",
        "RestrictNamespaces": "yes",
        "RestrictRealtime": "yes",
        "SystemCallArchitectures": "native",
        "RemoveIPC": "yes",
        "LockPersonality": "yes",
        "MemoryDenyWriteExecute": "yes",
        "RestrictSUIDSGID": "yes",
        "RestrictAddressFamilies": "AF_UNIX",
        "CPUAccounting": "yes",
        "CPUQuota": "200%",
        "MemoryAccounting": "yes",
        "MemoryMax": "2G",
        "MemorySwapMax": "0",
        "TasksAccounting": "yes",
        "TasksMax": "128",
        "LimitNOFILE": "4096",
        "OOMPolicy": "stop",
        "CapabilityBoundingSet": "",
        "AmbientCapabilities": "",
    },
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read_unit(path):
    """Read one bounded regular file without following links or accepting replacement."""
    path = Path(path).absolute()
    descriptor = os.open(
        path,
        os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | getattr(os, "O_CLOEXEC", 0),
    )
    try:
        before = os.fstat(descriptor)
        require(
            stat.S_ISREG(before.st_mode)
            and before.st_nlink == 1
            and before.st_uid in (0, os.getuid())
            and before.st_mode & 0o022 == 0,
            "systemd unit must be an owner-controlled singly-linked regular file",
        )
        require(0 < before.st_size <= MAX_UNIT_BYTES, "systemd unit size is invalid")
        data = bytearray()
        while len(data) <= MAX_UNIT_BYTES:
            block = os.read(descriptor, min(8192, MAX_UNIT_BYTES + 1 - len(data)))
            if not block:
                break
            data.extend(block)
        after = os.fstat(descriptor)
        named = os.stat(path, follow_symlinks=False)
        identity = lambda info: (
            info.st_dev,
            info.st_ino,
            info.st_mode,
            info.st_uid,
            info.st_nlink,
            info.st_size,
            info.st_mtime_ns,
            info.st_ctime_ns,
        )
        require(identity(before) == identity(after) == identity(named), "systemd unit identity changed")
        require(0 < len(data) <= MAX_UNIT_BYTES, "systemd unit size is invalid")
        return bytes(data)
    finally:
        os.close(descriptor)


def parse_unit(data):
    try:
        source = data.decode("utf-8", errors="strict")
    except UnicodeDecodeError as error:
        raise ValueError("systemd unit is not UTF-8") from error
    sections = {}
    section = None
    for number, raw in enumerate(source.splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith(("#", ";")):
            continue
        if line.startswith("[") and line.endswith("]"):
            section = line
            require(section in ("[Unit]", "[Service]", "[Install]"), f"unsupported unit section at line {number}")
            require(section not in sections, f"duplicate unit section {section}")
            sections[section] = {}
            continue
        require(section is not None and "=" in line, f"invalid unit directive at line {number}")
        key, value = line.split("=", 1)
        require(bool(key) and key.strip() == key, f"invalid unit key at line {number}")
        directives = sections[section]
        require(key not in directives, f"duplicate {key} directive in {section}")
        directives[key] = value
    require("[Unit]" in sections and "[Service]" in sections, "unit must contain Unit and Service sections")
    return sections


def verify_unit(data):
    sections = parse_unit(data)
    for section, expected in REQUIRED.items():
        actual = sections.get(section, {})
        for key, value in expected.items():
            require(actual.get(key) == value, f"{section} {key} must be {value!r}")
    service = sections["[Service]"]
    address_families = service["RestrictAddressFamilies"].split()
    require(address_families == ["AF_UNIX"], "shadow service must deny IPv4 and IPv6 socket families")
    exec_start = service.get("ExecStart", "")
    exec_stop_post = service.get("ExecStopPost", "")
    require("canary_systemd_service.py" in exec_start and " run " in exec_start,
            "unit must launch the fenced canary systemd wrapper")
    require("canary_systemd_service.py" in exec_stop_post and " recover-stale " in exec_stop_post,
            "unit must use fenced stale-state recovery")
    for command in (exec_start, exec_stop_post):
        require("--live" not in command and "--orders-enabled" not in command,
                "unit must not enable live execution or orders")
    require("APEXES_LIVE_TRADING_DISABLED" in Path(__file__).with_name("canary_supervisor.py").read_text(),
            "shadow supervisor must enforce the live-trading-disabled environment")
    return {
        "schema_version": 1,
        "static_contract_verified": True,
        "private_network_configured": True,
        "permitted_address_families": address_families,
        "cpu_quota": service["CPUQuota"],
        "memory_max": service["MemoryMax"],
        "memory_swap_max": service["MemorySwapMax"],
        "tasks_max": int(service["TasksMax"]),
        "open_files_max": int(service["LimitNOFILE"]),
        "deployment_authorized": False,
        "production_qualified": False,
        "note": "Static unit contract only; live systemd properties, namespace inode, cgroup limits and deployment are not observed.",
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--unit", type=Path, default=UNIT)
    args = parser.parse_args(argv)
    try:
        result = verify_unit(read_unit(args.unit))
        sys.stdout.write(json.dumps(result, sort_keys=True, separators=(",", ":")) + "\n")
        return 0
    except (OSError, ValueError, TypeError) as error:
        print(f"canary sandbox verification refused: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
