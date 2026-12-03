#!/usr/bin/env python3
"""Prepare the existing importable dashboard for file provisioning."""
import argparse
import json
import math
import os
import stat
import tempfile
import sys
from pathlib import Path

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
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        before = os.fstat(fd)
        if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1 or not 0 < before.st_size <= MAX_SOURCE:
            raise ValueError("invalid dashboard source")
        with os.fdopen(fd, "rb", closefd=False) as stream:
            raw = stream.read(MAX_SOURCE + 1)
        def identity(info):
            return (info.st_dev, info.st_ino, info.st_mode, info.st_nlink,
                    info.st_size, info.st_mtime_ns, info.st_ctime_ns)
        if len(raw) != before.st_size or identity(before) != identity(os.fstat(fd)) or identity(before) != identity(path.lstat()):
            raise ValueError("dashboard source changed")
        return json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs,
                          parse_float=finite_number, parse_constant=finite_number)
    finally:
        os.close(fd)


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
    # Same-directory hard link publishes a complete file exclusively. The
    # temporary file remains private until all bytes have been synced.
    with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".dashboard-", delete=False) as stream:
        staging = Path(stream.name)
        try:
            stream.write(data)
            stream.flush()
            os.fchmod(stream.fileno(), 0o644)  # Nonsecret Grafana input.
            os.fsync(stream.fileno())
            os.link(staging, path, follow_symlinks=False)
        finally:
            staging.unlink()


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
