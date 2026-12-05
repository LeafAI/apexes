#!/usr/bin/env python3
"""Collect a bounded sequence of fresh synthetic outage drill receipts.

The output directory must not exist. A manifest is published only after every
receipt passes its contract. Failed partial collections are removed.
"""
import argparse
import asyncio
import hashlib
import importlib.metadata
import json
from pathlib import Path
import shutil
import subprocess
import sys

import qualify_jetstream_cluster_outage as drill
import review_jetstream_cluster_outage as outage
import review_jetstream_outage_campaign as campaign


def encode(value):
    return (json.dumps(value, sort_keys=True, indent=2) + "\n").encode("utf-8")


def write_exclusive(path, raw):
    with path.open("xb") as target:
        target.write(raw)


async def collect(binary, count, root):
    drill.require(type(count) is int and campaign.MIN_RUNS <= count <= campaign.MAX_RUNS,
                  "invalid requested run count")
    root = Path(root)
    root.mkdir(mode=0o700)
    complete = False
    try:
        receipts = []
        for index in range(1, count + 1):
            value = await asyncio.wait_for(drill.run(binary), timeout=drill.DEADLINE)
            outage.review(value)
            raw = encode(value)
            digest = hashlib.sha256(raw).hexdigest()
            drill.require(digest not in {r["sha256"] for r in receipts},
                          "repeated receipt bytes")
            write_exclusive(root / f"run-{index}.json", raw)
            receipts.append({"run": index, "sha256": digest})
        manifest = encode({"schema_version": 1, "kind": "selected_jetstream_outage_campaign",
                           "receipts": receipts})
        write_exclusive(root / campaign.MANIFEST, manifest)
        expected = hashlib.sha256(manifest).hexdigest()
        result = campaign.selected(root, expected)
        complete = True
        return result
    finally:
        if not complete:
            shutil.rmtree(root)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nats-server", required=True)
    parser.add_argument("--runs", type=int, default=2)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        binary = str(Path(args.nats_server).resolve(strict=True))
        drill.require(importlib.metadata.version("nats-py") == "2.17.0", "wrong client version")
        drill.require(subprocess.check_output([binary, "--version"], text=True, timeout=5).strip()
                      == drill.SERVER, "wrong broker version")
        result = asyncio.run(collect(binary, args.runs, args.output))
    except (ValueError, OSError, RuntimeError, asyncio.TimeoutError, subprocess.SubprocessError):
        print("JetStream outage campaign qualification refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
