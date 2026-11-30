#!/usr/bin/env python3
"""Prepare the existing importable dashboard for file provisioning."""
import argparse
import json
from pathlib import Path

SOURCE = Path(__file__).resolve().parents[1] / "deploy/grafana/apexes-engine.json"
DATASOURCE_UID = "apexes-prometheus"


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
    dashboard = provision(json.loads(SOURCE.read_text(encoding="utf-8")))
    # Never overwrite another deployment's dashboard or follow an existing symlink.
    with args.output.open("x", encoding="utf-8") as output:
        json.dump(dashboard, output, indent=2, ensure_ascii=False)
        output.write("\n")


if __name__ == "__main__":
    main()
