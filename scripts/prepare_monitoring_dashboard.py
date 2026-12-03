#!/usr/bin/env python3
"""Prepare the existing importable dashboard for file provisioning."""
import argparse
import json
import math
import os
import stat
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="new dashboard JSON file")
    args = parser.parse_args()
    dashboard = provision(read_source(SOURCE))
    # Never overwrite another deployment's dashboard or follow an existing symlink.
    with args.output.open("x", encoding="utf-8") as output:
        json.dump(dashboard, output, indent=2, ensure_ascii=False)
        output.write("\n")


if __name__ == "__main__":
    main()
