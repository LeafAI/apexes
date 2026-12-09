#!/usr/bin/env python3
"""Fail-closed guard against reusing Apexes processes from an older build.

The launcher rebuilds its release binaries before opening the UI. An existing
engine or market-data gateway can nevertheless keep executing its old image,
and the UI may reuse that process for a new session. This guard only observes
process metadata; it never signals, stops, or restarts a process.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from typing import Iterable

MANAGED_BINARIES = (
    "apexes-operator",
    "apexes-engine",
    "apexes-market-data-gateway",
)
START_TIME_TOLERANCE_SECONDS = 2.0
PROCESS_LIST_TIMEOUT_SECONDS = 5


class GuardError(RuntimeError):
    """Raised when process state cannot be inspected safely."""


@dataclass(frozen=True)
class ManagedProcess:
    name: str
    pid: int
    started_at: float


@dataclass(frozen=True)
class StaleProcess:
    name: str
    pid: int
    started_at: float
    binary_mtime: float


def elapsed_seconds(value: str) -> int:
    """Parse ps elapsed time: mm:ss, hh:mm:ss, or dd-hh:mm:ss."""
    if not isinstance(value, str) or not value:
        raise ValueError("empty elapsed time")
    if value.count("-") > 1:
        raise ValueError("invalid elapsed time day separator")
    if "-" in value:
        day_text, clock = value.split("-", 1)
        if not day_text.isdecimal():
            raise ValueError("invalid elapsed time days")
        days = int(day_text)
        parts = clock.split(":")
        if len(parts) != 3:
            raise ValueError("day-qualified elapsed time must include hours, minutes and seconds")
    else:
        days = 0
        parts = value.split(":")
        if len(parts) not in (2, 3):
            raise ValueError("elapsed time must have two or three fields")
    if any(not part.isdecimal() for part in parts):
        raise ValueError("elapsed time fields must be non-negative integers")
    numbers = [int(part) for part in parts]
    if len(numbers) == 2:
        hours, minutes, seconds = 0, *numbers
    else:
        hours, minutes, seconds = numbers
    if minutes > 59 or seconds > 59:
        raise ValueError("elapsed time minutes and seconds must be below 60")
    return days * 86400 + hours * 3600 + minutes * 60 + seconds


def _managed_processes(
    output: str,
    *,
    bin_dir: Path,
    now: float,
) -> Iterable[ManagedProcess]:
    """Yield only processes whose executable is in this exact release dir."""
    for line_number, line in enumerate(output.splitlines(), start=1):
        fields = line.split(None, 2)
        if len(fields) != 3:
            continue
        pid_text, elapsed_text, command = fields
        if not pid_text.isdecimal():
            continue
        command_path = Path(command)
        candidate = command_path.name
        # Some ps implementations expose only the kernel comm field, which
        # can be a truncated basename rather than an executable path. A
        # managed-looking name without an absolute identity is ambiguous:
        # refusing is safer than silently reusing an old process.
        matches = [name for name in MANAGED_BINARIES if name == candidate or name.startswith(candidate)]
        if not matches:
            continue
        if not command_path.is_absolute() or len(matches) != 1 or candidate != matches[0]:
            pid = int(pid_text)
            raise GuardError(
                f"process listing does not provide an exact executable path for managed-looking PID {pid}"
            )
        executable = Path(os.path.realpath(command))
        name = executable.name
        if executable.parent != bin_dir:
            continue
        pid = int(pid_text)
        if pid <= 1:
            raise GuardError(f"process listing line {line_number} has an unsafe PID")
        try:
            elapsed = elapsed_seconds(elapsed_text)
        except ValueError as exc:
            raise GuardError(
                f"cannot determine start time for managed process {name} (pid {pid})"
            ) from exc
        yield ManagedProcess(name=name, pid=pid, started_at=now - elapsed)


def inspect_processes(
    bin_dir: str | os.PathLike[str],
    *,
    now: float | None = None,
    process_listing: str | None = None,
) -> list[StaleProcess]:
    """Return old managed processes; inability to inspect is a refusal."""
    release_dir = Path(os.path.realpath(bin_dir))
    if not release_dir.is_dir():
        raise GuardError("release binary directory is missing")
    mtimes: dict[str, float] = {}
    for name in MANAGED_BINARIES:
        path = release_dir / name
        try:
            metadata = path.stat()
        except OSError as exc:
            raise GuardError(f"cannot inspect freshly built binary {name}") from exc
        if not path.is_file() or not os.access(path, os.X_OK):
            raise GuardError(f"freshly built binary {name} is not an executable file")
        mtimes[name] = metadata.st_mtime

    if process_listing is None:
        try:
            result = subprocess.run(
                ["ps", "-axo", "pid=,etime=,comm="],
                capture_output=True,
                text=True,
                check=False,
                timeout=PROCESS_LIST_TIMEOUT_SECONDS,
            )
        except (OSError, subprocess.TimeoutExpired, UnicodeError) as exc:
            raise GuardError("cannot inspect running processes with ps") from exc
        if result.returncode != 0:
            raise GuardError("process inspection failed; refusing to launch")
        process_listing = result.stdout

    observed_now = time.time() if now is None else now
    stale: list[StaleProcess] = []
    for process in _managed_processes(process_listing, bin_dir=release_dir, now=observed_now):
        if mtimes[process.name] > process.started_at + START_TIME_TOLERANCE_SECONDS:
            stale.append(
                StaleProcess(
                    name=process.name,
                    pid=process.pid,
                    started_at=process.started_at,
                    binary_mtime=mtimes[process.name],
                )
            )
    return sorted(stale, key=lambda item: (item.name, item.pid))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bin_dir", type=Path, help="release directory just built by Cargo")
    args = parser.parse_args(argv)
    try:
        stale = inspect_processes(args.bin_dir)
    except GuardError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    if stale:
        print("ERROR: refusing to reuse Apexes processes started before this build:", file=sys.stderr)
        for process in stale:
            started = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(process.started_at))
            print(f"  {process.name} pid {process.pid}, started {started}", file=sys.stderr)
        print(
            "Stop the affected session through the Launcher after confirming no live session depends on it; "
            "then run the preflight again.",
            file=sys.stderr,
        )
        return 1
    print("  ok  no managed Apexes process is running a binary older than this build")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
