#!/usr/bin/env python3
"""Prepare the existing importable dashboard for file provisioning."""
import argparse
import json
import math
import os
import stat
import secrets
import sys
from pathlib import Path
from production_release_gate import identity, read_regular

SOURCE = Path(__file__).resolve().parents[1] / "deploy/grafana/apexes-engine.json"
DATASOURCE_UID = "apexes-prometheus"


MAX_SOURCE = 1024 * 1024
MAX_PANELS = 128


def unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate dashboard field")
        result[key] = value
    return result


def finite_number(value):
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("nonfinite dashboard number")
    return number


def read_source(path):
    path = Path(path).absolute()
    parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        parent_before = identity(os.fstat(parent))
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
        try:
            before = identity(os.fstat(fd))
            raw = bytearray()
            read_regular(fd, MAX_SOURCE, raw.extend)
            if before != identity(os.fstat(fd)) or before != identity(os.stat(path.name, dir_fd=parent, follow_symlinks=False)):
                raise ValueError("dashboard source changed")
            if parent_before != identity(os.fstat(parent)) or parent_before != identity(path.parent.lstat()):
                raise ValueError("dashboard source parent changed")
            return json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs,
                              parse_float=finite_number, parse_constant=finite_number)
        finally:
            os.close(fd)
    finally:
        os.close(parent)


def provision(value):
    if isinstance(value, dict):
        return {key: provision(item) for key, item in value.items() if key != "__inputs"}
    if isinstance(value, list):
        return [provision(item) for item in value]
    if value == "${DS_PROMETHEUS}":
        return DATASOURCE_UID
    return value


def prepare(source):
    if type(source) is not dict or source.get("uid") != "apexes-engine":
        raise ValueError("unexpected dashboard identity")
    inputs = source.get("__inputs")
    if (type(inputs) is not list or len(inputs) != 1 or type(inputs[0]) is not dict
            or inputs[0].get("name") != "DS_PROMETHEUS"
            or inputs[0].get("type") != "datasource"
            or inputs[0].get("pluginId") != "prometheus"):
        raise ValueError("unexpected dashboard input")
    panels = source.get("panels")
    if type(panels) is not list or not 1 <= len(panels) <= MAX_PANELS:
        raise ValueError("invalid dashboard panels")
    ids = set()
    expected = {"type": "prometheus", "uid": "${DS_PROMETHEUS}"}
    for panel in panels:
        if (type(panel) is not dict or type(panel.get("id")) is not int
                or panel["id"] <= 0 or panel["id"] in ids
                or panel.get("type") not in ("stat", "timeseries")
                or panel.get("datasource") != expected):
            raise ValueError("invalid panel identity or datasource")
        ids.add(panel["id"])
        targets = panel.get("targets")
        if type(targets) is not list or not 1 <= len(targets) <= 32:
            raise ValueError("invalid panel targets")
        refs = set()
        for target in targets:
            if (type(target) is not dict or type(target.get("refId")) is not str
                    or not target["refId"] or target["refId"] in refs
                    or type(target.get("expr")) is not str or not target["expr"].strip()
                    or target.get("datasource", expected) != expected):
                raise ValueError("invalid target identity or datasource")
            refs.add(target["refId"])
    result = provision(source)
    encoded = (json.dumps(result, indent=2, ensure_ascii=False, allow_nan=False) + "\n").encode("utf-8")
    if b"${DS_PROMETHEUS}" in encoded or len(encoded) > 4 * MAX_SOURCE:
        raise ValueError("invalid provisioned dashboard")
    return encoded


def publish(path, data):
    # The parent is pinned for staging, linking and cleanup. Only publish
    # complete bytes; never remove a final name after an ambiguous failure.
    path = Path(path).absolute()
    if not 0 < len(data) <= 4 * MAX_SOURCE:
        raise ValueError("invalid dashboard output size")
    parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        staging = ".dashboard-" + secrets.token_hex(16)
        fd = os.open(staging, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_NONBLOCK,
                     0o600, dir_fd=parent)
        try:
            with os.fdopen(fd, "wb", closefd=False) as stream:
                stream.write(data)
                stream.flush()
            os.fchmod(fd, 0o644)  # Nonsecret Grafana input.
            os.fsync(fd)
            before = identity(os.fstat(fd))
            if before != identity(os.stat(staging, dir_fd=parent, follow_symlinks=False)):
                raise ValueError("dashboard staging identity changed")
            os.lseek(fd, 0, os.SEEK_SET)
            retained = bytearray()
            read_regular(fd, 4 * MAX_SOURCE, retained.extend)
            if retained != data or before != identity(os.stat(staging, dir_fd=parent, follow_symlinks=False)):
                raise ValueError("dashboard staging changed")
            os.link(staging, path.name, src_dir_fd=parent, dst_dir_fd=parent, follow_symlinks=False)
            linked = os.fstat(fd)
            if linked.st_nlink != 2 or (linked.st_dev, linked.st_ino) != before[:2] or identity(linked) != identity(os.stat(path.name, dir_fd=parent, follow_symlinks=False)):
                raise ValueError("dashboard publication identity changed")
        finally:
            try:
                named = os.stat(staging, dir_fd=parent, follow_symlinks=False)
                held = os.fstat(fd)
                if (named.st_dev, named.st_ino) != (held.st_dev, held.st_ino):
                    raise ValueError("dashboard staging replaced")
                os.unlink(staging, dir_fd=parent)
            finally:
                os.close(fd)
        # The link/unlink changes ctime and link count. Verify the final
        # singly linked file, then sync its directory entry.
        out = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
        try:
            meta = os.fstat(out)
            if (meta.st_dev, meta.st_ino) != before[:2] or stat.S_IMODE(meta.st_mode) != 0o644 or meta.st_uid != os.geteuid():
                raise ValueError("dashboard output identity changed")
            final = identity(meta)
            retained = bytearray()
            read_regular(out, 4 * MAX_SOURCE, retained.extend)
            if retained != data:
                raise ValueError("dashboard output bytes changed")
            parent_before = identity(os.fstat(parent))
            os.fsync(parent)
            if final != identity(os.fstat(out)) or final != identity(os.stat(path.name, dir_fd=parent, follow_symlinks=False)) or parent_before != identity(os.fstat(parent)) or parent_before != identity(path.parent.lstat()):
                raise ValueError("dashboard publication changed")
        finally:
            os.close(out)
    finally:
        os.close(parent)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="new dashboard JSON file")
    args = parser.parse_args()
    try:
        dashboard = prepare(read_source(SOURCE))
        publish(args.output, dashboard)
    except (OSError, ValueError, RecursionError, OverflowError):
        print("Dashboard preparation refused; check trusted source and new output path.", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
